package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip19"
	_ "modernc.org/sqlite"
)

// postRelays は投稿・返信・通知の書き込み先。Fly の外向きIPは US 扱いになる
// ことがあり、書き込みで US を拒否するリレー（yabu.me の "Country US not allowed"）
// には publish できない。そのため書き込みは US ジオブロックのないリレーに限る。
// （yabu.me は読み取りは通るので subRelays には残す。下記 subscribeMentions 参照）
var postRelays = []string{
	"wss://nos.lol",
	"wss://relay.nostr.wirednet.jp",
	"wss://relay-jp.nostr.wirednet.jp",
	"wss://relay.primal.net",
	"wss://r.kojira.io",
}

// subRelays はメンション購読（読み取り）先。読み取りは US でも通るので、JPユーザーの
// 投稿先になりやすいリレー（yabu.me / r.kojira.io 等）を広めに購読してメンションの
// 取りこぼしを防ぐ。書き込み不可の yabu.me もここには含める。
var subRelays = []string{
	"wss://nos.lol",
	"wss://relay.nostr.wirednet.jp",
	"wss://relay-jp.nostr.wirednet.jp",
	"wss://relay.primal.net",
	"wss://yabu.me",
	"wss://r.kojira.io",
}

// ── Nostr ──────────────────────────────────────────────

func decodeNsec(nsec string) string {
	_, data, err := nip19.Decode(strings.TrimSpace(nsec))
	if err != nil {
		log.Fatalf("Failed to decode nsec: %v", err)
	}
	skHex, ok := data.(string)
	if !ok {
		log.Fatalf("Unexpected type from nip19.Decode: %T", data)
	}
	return skHex
}

// relayPool は購読・投稿・プロフィール取得で共有するリレー接続プール。
// 投稿のたびに新規接続せず、EnsureRelay で既存の接続を使い回す。
var relayPool *nostr.SimplePool

// publishTimeout は1回の投稿（全リレー分）にかける上限時間。
// 応答の遅いリレーがあっても、ここで打ち切って次の処理に進む。
const publishTimeout = 15 * time.Second

func publishEvent(ctx context.Context, ev nostr.Event) bool {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	var wg sync.WaitGroup
	var successCount int32
	for _, url := range postRelays {
		url := url
		wg.Add(1)
		go func() {
			defer wg.Done()
			relay, err := relayPool.EnsureRelay(url)
			if err != nil {
				log.Printf("❌ Connect failed (%s): %v", url, err)
				return
			}
			if err := relay.Publish(ctx, ev); err != nil {
				log.Printf("❌ Publish failed (%s): %v", url, err)
				return
			}
			log.Printf("✅ Published (%s): %s", url, ev.ID)
			atomic.AddInt32(&successCount, 1)
		}()
	}
	wg.Wait()
	return atomic.LoadInt32(&successCount) > 0
}

// urlTags は本文に含まれる http(s) URL を NIP-24 の `r`（参照）タグにして返す。
// タグは必ず投稿本文から組み立て、本文とタグの参照先がずれないようにする。
func urlTags(content string) nostr.Tags {
	tags := nostr.Tags{}
	seen := map[string]bool{}
	for _, field := range strings.Fields(content) {
		if !strings.HasPrefix(field, "http://") && !strings.HasPrefix(field, "https://") {
			continue
		}
		u := strings.TrimRight(field, ".,;:!?)]}\"'、。）」』】！？")
		if seen[u] {
			continue
		}
		seen[u] = true
		tags = append(tags, nostr.Tag{"r", u})
	}
	return tags
}

// ── プロフィール（kind:0）──────────────────────────────

// ensureBotFlag は kind:0 に NIP-24 の "bot": true を立てる。kind:0 は置換
// イベントなので、既存プロフィールを取得して bot だけ足して publish する
// （name や picture を消さないため）。取得できなかったときは上書きで既存
// プロフィールを失わないよう、何もしない。
func ensureBotFlag(ctx context.Context, skHex, pubkey string) {
	current := fetchProfile(ctx, pubkey, 15*time.Second)
	if current == nil {
		log.Printf("⚠️ kind:0 を取得できなかったので bot フラグの設定を見送り")
		return
	}
	var profile map[string]any
	if err := json.Unmarshal([]byte(current.Content), &profile); err != nil {
		log.Printf("⚠️ kind:0 のJSONを解釈できないので bot フラグの設定を見送り: %v", err)
		return
	}
	if bot, ok := profile["bot"].(bool); ok && bot {
		log.Printf("🤖 kind:0 の bot フラグは設定済み")
		return
	}
	profile["bot"] = true
	content, err := json.Marshal(profile)
	if err != nil {
		log.Printf("❌ kind:0 のJSON生成に失敗: %v", err)
		return
	}
	ev := nostr.Event{
		Kind:      nostr.KindProfileMetadata,
		CreatedAt: nostr.Timestamp(time.Now().Unix()),
		Tags:      current.Tags,
		Content:   string(content),
	}
	if err := ev.Sign(skHex); err != nil {
		log.Printf("❌ kind:0 の署名に失敗: %v", err)
		return
	}
	if publishEvent(ctx, ev) {
		log.Printf("🤖 kind:0 に bot フラグを設定した")
	}
}

// fetchProfile は subRelays から kind:0 を取得する。リレーごとに古い版が
// 残っていることがあるため、取得できた中で created_at が最新のものを返す。
// 接続は relayPool のものを使い回す。
func fetchProfile(ctx context.Context, pubkey string, timeout time.Duration) *nostr.Event {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	filter := nostr.Filter{
		Kinds:   []int{nostr.KindProfileMetadata},
		Authors: []string{pubkey},
		Limit:   1,
	}
	var latest *nostr.Event
	// SubManyEose は urls を書き換えるのでコピーを渡す
	urls := append([]string(nil), subRelays...)
	for ie := range relayPool.SubManyEose(ctx, urls, nostr.Filters{filter}) {
		if latest == nil || ie.Event.CreatedAt > latest.CreatedAt {
			latest = ie.Event
		}
	}
	return latest
}

// ── Status (進行中インシデントのスナップショットを保持) ──

// incidentSnapshot は poll が取得した最新のインシデント一覧をメモリに保持する。
// メンション（「ステータス」等）への応答は、毎回 status.claude.com を叩かず
// このスナップショットから「現在進行中の障害」を組み立てる。
type incidentSnapshot struct {
	mu        sync.RWMutex
	incidents []incidentPayload
	updatedAt time.Time
	primed    bool // 一度でも取得に成功したか
}

var incidentList = &incidentSnapshot{}

func (s *incidentSnapshot) set(list []incidentPayload) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.incidents = list
	s.updatedAt = time.Now()
	s.primed = true
}

func (s *incidentSnapshot) get() ([]incidentPayload, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.incidents, s.primed
}

// ongoingStatuses は「対応中」とみなすインシデントステータス。
var ongoingStatuses = map[string]bool{
	"investigating": true,
	"identified":    true,
	"monitoring":    true,
}

// buildStatusMessage は現在進行中の障害を時刻付きの一覧で返す。
// 進行中の障害がなければ「いま対応中の障害はないよ」を返す。
func buildStatusMessage() string {
	incs, primed := incidentList.get()
	if !primed {
		return "まだステータスを確認できてないよ！\nちょっと待ってね！"
	}
	var lines []string
	for _, inc := range incs {
		if !ongoingStatuses[inc.Status] {
			continue
		}
		lines = append(lines, fmt.Sprintf("📡 %s", inc.Name))
		lines = append(lines, fmt.Sprintf("　🕐 %s（%s）", incidentTimeJST(inc), inc.Status))
	}
	if len(lines) == 0 {
		return "いま対応中の障害はないよ"
	}
	return "いま対応中の障害だよ！\n\n" + strings.Join(lines, "\n")
}

// incidentTimeJST はインシデントの最終更新時刻を JST の "M/D HH:MM JST" で返す。
// updated_at → created_at → started_at の順に利用できるものを使う。
func incidentTimeJST(inc incidentPayload) string {
	for _, iso := range []string{inc.UpdatedAt, inc.CreatedAt, inc.StartedAt} {
		if iso == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339, iso); err == nil {
			return t.In(time.FixedZone("JST", 9*3600)).Format("1/2 15:04") + " JST"
		}
	}
	return "時刻不明"
}

// notifyOwner はオーナー宛に kind:1 ノート（p タグ付き）を投稿して通知する。
// 本文冒頭に NIP-27 メンション（nostr:npub1...）を埋め込み、クライアントで
// @表示されるようにする。ステータス取得エラー／復旧の連絡に使う。
// ownerPubkey が空なら何もしない。
func notifyOwner(ctx context.Context, skHex, ownerPubkey, msg string) {
	if ownerPubkey == "" {
		return
	}
	content := msg
	if npub, err := nip19.EncodePublicKey(ownerPubkey); err == nil {
		content = "nostr:" + npub + "\n" + msg
	}
	ev := nostr.Event{
		Kind:      nostr.KindTextNote,
		CreatedAt: nostr.Timestamp(time.Now().Unix()),
		Tags:      nostr.Tags{{"p", ownerPubkey}},
		Content:   content,
	}
	if err := ev.Sign(skHex); err != nil {
		log.Printf("❌ notifyOwner sign failed: %v", err)
		return
	}
	publishEvent(ctx, ev)
}

// ── Webhook投稿フォーマット ────────────────────────────

func formatStatus(status string) string {
	label := strings.ToUpper(strings.ReplaceAll(status, "_", " "))
	switch status {
	case "resolved", "operational":
		return fmt.Sprintf("✧ %s ✧", label)
	case "investigating", "identified", "monitoring":
		return fmt.Sprintf("💡 %s 💡", label)
	default:
		return fmt.Sprintf("⚠️ %s ⚠️", label)
	}
}

func cleanComponentName(name string) string {
	idx := strings.Index(name, " (")
	if idx >= 0 {
		return name[:idx]
	}
	return name
}

type ComponentItem struct {
	Name string `json:"name"`
}

func formatComponents(components []ComponentItem) string {
	if len(components) == 0 {
		return ""
	}
	names := make([]string, 0, len(components))
	for _, c := range components {
		names = append(names, cleanComponentName(c.Name))
	}
	var chunks []string
	for i := 0; i < len(names); i += 3 {
		end := i + 3
		if end > len(names) {
			end = len(names)
		}
		chunks = append(chunks, strings.Join(names[i:end], "・"))
	}
	return strings.Join(chunks, "\n\u3000\u3000")
}

// ── インシデント整形（webhook/poll共通）─────────────────

// Incident は incidents.json / webhook の両方から組み立てる共通の中間表現。
type Incident struct {
	ID         string
	UpdatedAt  string
	Name       string
	Status     string
	Shortlink  string
	Components []ComponentItem
	LatestBody string
}

func (inc Incident) dedupKey() string {
	return fmt.Sprintf("%s:%s", inc.ID, inc.UpdatedAt)
}

// formatIncidentLines は Nostr 投稿本文を組み立てる。webhookとpollで共通利用。
func formatIncidentLines(inc Incident) string {
	var lines []string
	lines = append(lines, "ステータスが更新されたよ！", "")
	lines = append(lines, fmt.Sprintf("📡 %s", inc.Name), "")
	lines = append(lines, formatStatus(inc.Status))
	if inc.LatestBody != "" {
		lines = append(lines, "", fmt.Sprintf("💬 %s", inc.LatestBody))
	}
	if cs := formatComponents(inc.Components); cs != "" {
		lines = append(lines, fmt.Sprintf("🖇️ %s", cs))
	}
	if inc.Shortlink != "" {
		lines = append(lines, fmt.Sprintf("🔗 %s", inc.Shortlink))
	}
	return strings.Join(lines, "\n")
}

// postResult は postIncident の結果を表す（webhook の応答コード分岐に使う）。
type postResult int

const (
	postFailed    postResult = iota // 投稿失敗 or DBエラー（リトライ可）
	postPosted                      // 新規に投稿した
	postDuplicate                   // 既に処理済みで投稿しなかった
)

// postIncident は重複チェック→Nostr投稿を一括で行う。
//
// webhook と poll は併走するため、投稿の「前」に db.claim でキーを原子的に確保し、
// 確保できた経路だけが投稿する。これにより同じインシデント更新が両経路から
// 二重投稿されるレースを防ぐ。投稿に失敗した場合は unclaim でキーを戻し、
// 次回（webhook再送やポーリング）でリトライできるようにする。
func postIncident(ctx context.Context, db *DB, skHex string, inc Incident, source string) postResult {
	key := inc.dedupKey()
	claimed, err := db.claim(key)
	if err != nil {
		// DBエラー時は安全側に倒して投稿しない（誤った二重投稿を避ける）。
		log.Printf("❌ DB error (%s): %v", source, err)
		return postFailed
	}
	if !claimed {
		return postDuplicate // 既に他経路が処理済み（重複）
	}
	content := formatIncidentLines(inc)
	ev := nostr.Event{
		Kind:      nostr.KindTextNote,
		CreatedAt: nostr.Timestamp(time.Now().Unix()),
		Tags:      urlTags(content),
		Content:   content,
	}
	if err := ev.Sign(skHex); err != nil {
		log.Printf("❌ Sign failed (%s): %v", source, err)
		db.unclaim(key)
		return postFailed
	}
	if publishEvent(ctx, ev) {
		log.Printf("✅ Posted incident via %s: %s (%s)", source, inc.Name, inc.Status)
		return postPosted
	}
	log.Printf("⚠️ All relays failed (%s)", source)
	db.unclaim(key)
	return postFailed
}

// ── インシデントポーリング ─────────────────────────────

const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

// incidentPayload は incidents.json と webhook の incident オブジェクトに共通の
// JSON 形。両経路でこの型をパースし、toIncident で投稿用の Incident に変換する。
type incidentPayload struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	Status          string          `json:"status"`
	CreatedAt       string          `json:"created_at"`
	UpdatedAt       string          `json:"updated_at"`
	StartedAt       string          `json:"started_at"`
	Shortlink       string          `json:"shortlink"`
	Components      []ComponentItem `json:"components"`
	IncidentUpdates []struct {
		Body string `json:"body"`
	} `json:"incident_updates"`
}

func (p incidentPayload) toIncident() Incident {
	inc := Incident{
		ID:         p.ID,
		UpdatedAt:  p.UpdatedAt,
		Name:       p.Name,
		Status:     p.Status,
		Shortlink:  p.Shortlink,
		Components: p.Components,
	}
	if len(p.IncidentUpdates) > 0 {
		inc.LatestBody = p.IncidentUpdates[0].Body
	}
	return inc
}

type incidentsResponse struct {
	Incidents []incidentPayload `json:"incidents"`
}

func fetchIncidents(ctx context.Context, client *http.Client) (*incidentsResponse, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", "https://status.claude.com/api/v2/incidents.json", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var parsed incidentsResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, err
	}
	return &parsed, nil
}

// fetchIncidentsWithRetry は一時的なタイムアウト等に備えて1回だけリトライする。
// 最悪ケースでも 30s + 5s + 30s = 65s で、90秒のポーリング間隔に収まる。
func fetchIncidentsWithRetry(ctx context.Context, client *http.Client) (*incidentsResponse, error) {
	data, err := fetchIncidents(ctx, client)
	if err == nil {
		return data, nil
	}
	select {
	case <-ctx.Done():
		return nil, err
	case <-time.After(5 * time.Second):
	}
	return fetchIncidents(ctx, client)
}

func pollIncidents(ctx context.Context, db *DB, skHex, ownerPubkey string) {
	const interval = 90 * time.Second
	client := &http.Client{Timeout: 30 * time.Second}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// 起動直後の既存インシデントは「既読」として記録だけして投稿しない
	// （再起動のたびに過去インシデントを蒸し返さないため）。
	primeSeen(ctx, db, client)

	// 散発的なタイムアウトでは通知せず、failThreshold サイクル連続で失敗した
	// ときにだけオーナーへ通知する（通知後は復旧時に一回だけ知らせる）。
	const failThreshold = 3 // 90秒×3サイクル ≒ 4.5分の連続失敗で通知
	consecFails := 0
	notified := false

	log.Printf("🔁 Incident polling started (interval=%s)", interval)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			data, err := fetchIncidentsWithRetry(ctx, client)
			if err != nil {
				consecFails++
				log.Printf("⚠️ poll fetch failed (%d連続): %v", consecFails, err)
				if consecFails >= failThreshold && !notified {
					notifyOwner(ctx, skHex, ownerPubkey,
						fmt.Sprintf("⚠️ ステータスの取得に失敗してるみたい…\nエラー: %v\n\n直ったらまた知らせるね！", err))
					notified = true
				}
				continue
			}
			if notified {
				notifyOwner(ctx, skHex, ownerPubkey, "✅ ステータスの取得が復活したよ！")
			}
			consecFails = 0
			notified = false
			incidentList.set(data.Incidents)
			for _, raw := range data.Incidents {
				postIncident(ctx, db, skHex, raw.toIncident(), "poll")
			}
		}
	}
}

// primeSeen は起動時に現在のインシデント群を既読として記録するだけ（投稿しない）。
func primeSeen(ctx context.Context, db *DB, client *http.Client) {
	data, err := fetchIncidentsWithRetry(ctx, client)
	if err != nil {
		log.Printf("⚠️ primeSeen fetch failed (起動時の既読登録をスキップ): %v", err)
		return
	}
	incidentList.set(data.Incidents)
	n := 0
	for _, raw := range data.Incidents {
		if claimed, _ := db.claim(raw.toIncident().dedupKey()); claimed {
			n++
		}
	}
	log.Printf("🔖 primeSeen: %d 件の既存インシデントを既読登録", n)
}

// ── SQLite 重複チェック ────────────────────────────────

type DB struct {
	db *sql.DB
	mu sync.Mutex
}

func newDB(path string) (*DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS webhook_logs (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		incident_key TEXT NOT NULL UNIQUE,
		received_at DATETIME DEFAULT CURRENT_TIMESTAMP
	)`)
	if err != nil {
		return nil, err
	}
	return &DB{db: db}, nil
}

// claim は key を webhook_logs に登録し、今回新規に登録できたら true を返す。
// INSERT OR IGNORE の RowsAffected を見ることで「確認」と「登録」を1つの
// 操作で原子的に行い、webhook と poll が同じインシデントを同時処理しても
// 二重投稿しないようにする。webhook とポーリングは共通のキー空間を使う。
func (d *DB) claim(key string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	res, err := d.db.Exec(`INSERT OR IGNORE INTO webhook_logs (incident_key) VALUES (?)`, key)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n > 0 {
		// 新規登録したときだけ古い履歴を掃除する。incidents.json は直近50件程度を
		// 返すので、それより十分多い件数を残して「一覧に残っている古いインシデントの
		// 履歴が消えて再投稿される」ことを防ぐ。
		if _, delErr := d.db.Exec(`DELETE FROM webhook_logs WHERE id NOT IN (SELECT id FROM webhook_logs ORDER BY id DESC LIMIT 2000)`); delErr != nil {
			log.Printf("⚠️ webhook_logs cleanup failed: %v", delErr)
		}
	}
	return n > 0, nil
}

// unclaim は claim 済みの key を取り消す。投稿に失敗したときに呼び、
// 次回（webhook再送やポーリング）でリトライできるようにする。
func (d *DB) unclaim(key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, err := d.db.Exec(`DELETE FROM webhook_logs WHERE incident_key = ?`, key)
	return err
}

// ── メンション購読 ─────────────────────────────────────

const (
	mentionQueueSize  = 32               // 返信待ちキューの長さ（溢れた分は捨てる）
	mentionWorkers    = 2                // 返信処理の同時実行数
	mentionMaxAge     = 10 * time.Minute // これより古いメンションには反応しない
	seenTTL           = 30 * time.Minute // イベントIDの重複排除を覚えておく時間
	replyWindow       = 10 * time.Minute // 返信頻度制限の窓
	replyPerAuthor    = 3                // 1人あたり replyWindow 内に返す上限
	replyGlobal       = 30               // 全体で replyWindow 内に返す上限
	botCacheTTL       = 6 * time.Hour    // 相手の kind:0（bot判定）のキャッシュ
	botCacheMissTTL   = 30 * time.Minute // kind:0 が取れなかったときのキャッシュ
	botProfileTimeout = 5 * time.Second
)

// mentionGuard はメンション返信の重複排除・頻度制限・bot判定をまとめて持つ。
// 複数リレーから同じメンションが届いても1回だけ返信し、bot同士の返信ループや
// 連投で大量に投稿しないようにする。
type mentionGuard struct {
	mu       sync.Mutex
	seen     map[string]time.Time
	replies  map[string][]time.Time // author -> 返信した時刻
	all      []time.Time
	botCache map[string]botCacheEntry
}

type botCacheEntry struct {
	isBot   bool
	expires time.Time
}

func newMentionGuard() *mentionGuard {
	return &mentionGuard{
		seen:     map[string]time.Time{},
		replies:  map[string][]time.Time{},
		botCache: map[string]botCacheEntry{},
	}
}

// firstSeen はイベントIDを記録し、初めて見たものなら true を返す。
func (g *mentionGuard) firstSeen(id string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if _, ok := g.seen[id]; ok {
		return false
	}
	g.seen[id] = now
	if len(g.seen) > 1000 {
		for k, t := range g.seen {
			if now.Sub(t) > seenTTL {
				delete(g.seen, k)
			}
		}
	}
	return true
}

func recent(ts []time.Time, now time.Time) []time.Time {
	out := ts[:0]
	for _, t := range ts {
		if now.Sub(t) < replyWindow {
			out = append(out, t)
		}
	}
	return out
}

// allowReply は頻度制限内なら返信枠を1つ確保して true を返す。
func (g *mentionGuard) allowReply(author string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	g.all = recent(g.all, now)
	for a, ts := range g.replies {
		if ts = recent(ts, now); len(ts) == 0 {
			delete(g.replies, a)
		} else {
			g.replies[a] = ts
		}
	}
	if len(g.all) >= replyGlobal || len(g.replies[author]) >= replyPerAuthor {
		return false
	}
	g.all = append(g.all, now)
	g.replies[author] = append(g.replies[author], now)
	return true
}

// isBot は相手の kind:0 に NIP-24 の "bot": true が立っているかを返す。
// 結果はキャッシュし、同じ相手について何度もリレーに問い合わせない。
func (g *mentionGuard) isBot(ctx context.Context, pubkey string) bool {
	g.mu.Lock()
	if e, ok := g.botCache[pubkey]; ok && time.Now().Before(e.expires) {
		g.mu.Unlock()
		return e.isBot
	}
	g.mu.Unlock()

	isBot := false
	ttl := botCacheMissTTL
	if prof := fetchProfile(ctx, pubkey, botProfileTimeout); prof != nil {
		ttl = botCacheTTL
		var m map[string]any
		if json.Unmarshal([]byte(prof.Content), &m) == nil {
			isBot, _ = m["bot"].(bool)
		}
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	for k, e := range g.botCache {
		if now.After(e.expires) {
			delete(g.botCache, k)
		}
	}
	g.botCache[pubkey] = botCacheEntry{isBot: isBot, expires: now.Add(ttl)}
	return isBot
}

func subscribeMentions(ctx context.Context, skHex string, myPubkey string) {
	guard := newMentionGuard()

	// 返信は固定数のワーカーで処理する（受信1件ごとに goroutine を作らない）。
	queue := make(chan *nostr.Event, mentionQueueSize)
	for i := 0; i < mentionWorkers; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case ev := <-queue:
					replyToMention(ctx, guard, skHex, ev)
				}
			}
		}()
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		log.Printf("📡 Subscribing to mentions via SimplePool...")
		// 購読ごとに子コンテキストを作り、再購読前に cancel して古い購読を閉じる。
		// リレー接続自体は relayPool で投稿と共有し、使い回す。
		subCtx, cancel := context.WithCancel(ctx)
		since := nostr.Timestamp(time.Now().Unix())
		filters := []nostr.Filter{{
			Kinds: []int{nostr.KindTextNote},
			Tags:  nostr.TagMap{"p": []string{myPubkey}},
			Since: &since,
		}}

		// SubMany は urls を書き換えるのでコピーを渡す
		urls := append([]string(nil), subRelays...)
		events := relayPool.SubMany(subCtx, urls, filters)
		log.Printf("📡 Subscribed to mentions for %s", myPubkey)

		for ie := range events {
			ev := ie.Event
			if ev.PubKey == myPubkey {
				continue // 自分の投稿には反応しない（返信ループ防止）
			}
			if !guard.firstSeen(ev.ID) {
				continue // 別リレーから届いた同じイベント
			}
			if time.Since(ev.CreatedAt.Time()) > mentionMaxAge {
				log.Printf("⏭️ 古いメンションなので無視: %s", ev.ID)
				continue
			}
			log.Printf("📨 Mention from %s: %s", ev.PubKey, ev.Content)
			select {
			case queue <- ev:
			default:
				log.Printf("⚠️ 返信キューが満杯なのでメンションを破棄: %s", ev.ID)
			}
		}

		cancel()
		log.Printf("⚠️ SubMany ended, reconnecting in 5s")
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

// replyToMention は1件のメンションに返信する。bot アカウントや頻度制限を
// 超えた相手には返信しない。
func replyToMention(ctx context.Context, guard *mentionGuard, skHex string, ev *nostr.Event) {
	if guard.isBot(ctx, ev.PubKey) {
		log.Printf("🤖 bot からのメンションなので返信しない: %s", ev.PubKey)
		return
	}
	if !guard.allowReply(ev.PubKey) {
		log.Printf("⏳ 返信の頻度制限に達したので返信しない: %s", ev.PubKey)
		return
	}
	lower := strings.ToLower(ev.Content)
	var msg string
	if strings.Contains(lower, "ステータス") || strings.Contains(lower, "status") {
		msg = buildStatusMessage()
	} else {
		cries := []string{"うにー！", "うににー！", "うにちゃんだよ！", "うにゅ！", "うにゅう！", "うにぃ！", "うにうに！", "よんだ？", "はーい！", "とげとげ〜！", "だいすき〜！", "監視中！👀", "https://youtu.be/Chb0xKDTPQA"}
		msg = cries[time.Now().UnixNano()%int64(len(cries))]
	}
	tags := nostr.Tags{
		{"e", ev.ID, "", "reply"},
		{"p", ev.PubKey},
	}
	tags = append(tags, urlTags(msg)...)
	reply := nostr.Event{
		Kind:      nostr.KindTextNote,
		CreatedAt: nostr.Timestamp(time.Now().Unix()),
		Tags:      tags,
		Content:   msg,
	}
	if err := reply.Sign(skHex); err != nil {
		log.Printf("❌ Sign failed: %v", err)
		return
	}
	publishEvent(ctx, reply)
}

// ── Webhook HTTPサーバー ───────────────────────────────

type WebhookPayload struct {
	ComponentUpdate *struct{}        `json:"component_update"`
	Incident        *incidentPayload `json:"incident"`
	Page            *struct {
		StatusIndicator   string `json:"status_indicator"`
		StatusDescription string `json:"status_description"`
	} `json:"page"`
}

const (
	webhookMaxBody     = 1 << 20 // 1MB。Statuspage のペイロードは数KB程度
	webhookConcurrency = 4       // webhook の同時処理数
)

// webhookAuthorized は WEBHOOK_SECRET と照合する。Statuspage の webhook には
// 署名がないため、購読URLにシークレットを含めて送信元を確認する。
// 受け付ける形：パス /<secret>、クエリ ?token=<secret>、ヘッダ X-Webhook-Token。
// secret が空のときは従来どおり認証なしで受け付ける。
func webhookAuthorized(r *http.Request, secret string) bool {
	if secret == "" {
		return true
	}
	candidates := []string{
		strings.Trim(r.URL.Path, "/"),
		r.URL.Query().Get("token"),
		r.Header.Get("X-Webhook-Token"),
	}
	for _, c := range candidates {
		if c != "" && subtle.ConstantTimeCompare([]byte(c), []byte(secret)) == 1 {
			return true
		}
	}
	return false
}

func webhookHandler(ctx context.Context, db *DB, skHex, secret string) http.HandlerFunc {
	sem := make(chan struct{}, webhookConcurrency)
	// page（全体ステータス）webhook の重複排除。直前に投稿した内容と同じなら投稿しない。
	var pageMu sync.Mutex
	lastPage := ""

	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, "OK")
			return
		}

		if !webhookAuthorized(r, secret) {
			log.Printf("🚫 webhook を拒否（シークレット不一致）: %s", r.RemoteAddr)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, webhookMaxBody))
		if err != nil {
			http.Error(w, "read error", http.StatusRequestEntityTooLarge)
			return
		}

		var payload WebhookPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "parse error", http.StatusBadRequest)
			return
		}

		// component_update 単独（incident を伴わない）のときだけ無視する。
		// incident が同居するペイロードでは下のインシデント処理に進める。
		if payload.ComponentUpdate != nil && payload.Incident == nil {
			fmt.Fprint(w, "Ignored (component_update only)")
			return
		}

		if payload.Incident != nil {
			inc := payload.Incident.toIncident()
			log.Printf("📋 Webhook incident: %s (%s)", inc.Name, inc.Status)
			switch postIncident(ctx, db, skHex, inc, "webhook") {
			case postPosted:
				fmt.Fprint(w, "Posted!")
			case postDuplicate:
				fmt.Fprint(w, "Ignored (duplicate)")
			default:
				http.Error(w, "publish failed", http.StatusInternalServerError)
			}
			return
		}

		if payload.Page != nil {
			var lines []string
			lines = append(lines, "ステータスが更新されたよ！", "")
			lines = append(lines, formatStatus(payload.Page.StatusIndicator))
			if payload.Page.StatusDescription != "" {
				lines = append(lines, "", fmt.Sprintf("💬 %s", payload.Page.StatusDescription))
			}
			content := strings.Join(lines, "\n")

			pageMu.Lock()
			defer pageMu.Unlock()
			if content == lastPage {
				fmt.Fprint(w, "Ignored (duplicate)")
				return
			}

			ev := nostr.Event{
				Kind:      nostr.KindTextNote,
				CreatedAt: nostr.Timestamp(time.Now().Unix()),
				Tags:      nostr.Tags{},
				Content:   content,
			}
			if err := ev.Sign(skHex); err != nil {
				log.Printf("❌ Sign failed: %v", err)
				http.Error(w, "sign error", http.StatusInternalServerError)
				return
			}
			if publishEvent(ctx, ev) {
				lastPage = content
				fmt.Fprint(w, "Posted!")
			} else {
				log.Printf("⚠️ All relays failed for webhook")
				http.Error(w, "publish failed", http.StatusInternalServerError)
			}
			return
		}

		fmt.Fprint(w, "Ignored (unknown payload)")
	}
}

// ── main ───────────────────────────────────────────────

// defaultOwnerNpub はステータス取得エラー／復旧の通知先（オーナー）。
// 環境変数 OWNER_NPUB で上書きできる。
const defaultOwnerNpub = "npub1s2es6vzyg9cwd2xgr85yqm3k9gmf2322gctcjn8zwphnssxxcqpsw829jv"

// ownerPubkeyHex は通知先 npub を hex pubkey に変換する。
// 不正な値なら空文字を返し、通知を無効化する（bot 自体は止めない）。
func ownerPubkeyHex() string {
	npub := os.Getenv("OWNER_NPUB")
	if npub == "" {
		npub = defaultOwnerNpub
	}
	_, data, err := nip19.Decode(strings.TrimSpace(npub))
	if err != nil {
		log.Printf("⚠️ OWNER_NPUB decode失敗、オーナー通知を無効化: %v", err)
		return ""
	}
	hex, ok := data.(string)
	if !ok {
		log.Printf("⚠️ OWNER_NPUB 想定外の型 %T、オーナー通知を無効化", data)
		return ""
	}
	return hex
}

func main() {
	nsec := os.Getenv("MY_NSEC")
	if nsec == "" {
		log.Fatal("MY_NSEC is required")
	}

	skHex := decodeNsec(nsec)
	pubkey, err := nostr.GetPublicKey(skHex)
	if err != nil {
		log.Fatalf("Failed to get pubkey: %v", err)
	}
	log.Printf("My pubkey: %s", pubkey)

	ownerPubkey := ownerPubkeyHex()
	if ownerPubkey != "" {
		log.Printf("Owner pubkey (通知先): %s", ownerPubkey)
	}

	dbPath := os.Getenv("DB_PATH")
	if dbPath == "" {
		dbPath = "/data/unychan.db"
	}
	db, err := newDB(dbPath)
	if err != nil {
		log.Fatalf("Failed to open DB: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	relayPool = nostr.NewSimplePool(ctx)

	// kind:0 の bot フラグ（NIP-24）を確認し、未設定なら立てる
	go ensureBotFlag(ctx, skHex, pubkey)

	go subscribeMentions(ctx, skHex, pubkey)

	// インシデントポーリング（webhookと併用。webhookの遅延をポーリングで補う）
	go pollIncidents(ctx, db, skHex, ownerPubkey)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	webhookSecret := strings.TrimSpace(os.Getenv("WEBHOOK_SECRET"))
	if webhookSecret == "" {
		log.Printf("⚠️ WEBHOOK_SECRET が未設定なので webhook を認証なしで受け付けている（fly secrets set WEBHOOK_SECRET=... で有効化）")
	}
	http.HandleFunc("/", webhookHandler(ctx, db, skHex, webhookSecret))
	srv := &http.Server{
		Addr:              ":" + port,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	go func() {
		log.Printf("HTTP server listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down...")
	srv.Shutdown(context.Background())
}
