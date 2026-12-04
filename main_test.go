package main

import (
	"net/http/httptest"
	"testing"
)

func TestMentionGuardFirstSeen(t *testing.T) {
	g := newMentionGuard()
	if !g.firstSeen("a") {
		t.Fatal("初回は true のはず")
	}
	if g.firstSeen("a") {
		t.Fatal("同じIDの2回目は false のはず")
	}
}

func TestMentionGuardAllowReply(t *testing.T) {
	g := newMentionGuard()
	for i := 0; i < replyPerAuthor; i++ {
		if !g.allowReply("alice") {
			t.Fatalf("%d 回目は許可されるはず", i+1)
		}
	}
	if g.allowReply("alice") {
		t.Fatal("上限を超えたら拒否されるはず")
	}
	if !g.allowReply("bob") {
		t.Fatal("別の相手は許可されるはず")
	}
}

func TestWebhookAuthorized(t *testing.T) {
	cases := []struct {
		target, header, secret string
		want                   bool
	}{
		{"/", "", "", true},
		{"/", "", "s3cret", false},
		{"/s3cret", "", "s3cret", true},
		{"/?token=s3cret", "", "s3cret", true},
		{"/?token=wrong", "", "s3cret", false},
		{"/", "s3cret", "s3cret", true},
		{"/other", "", "s3cret", false},
	}
	for _, c := range cases {
		r := httptest.NewRequest("POST", c.target, nil)
		if c.header != "" {
			r.Header.Set("X-Webhook-Token", c.header)
		}
		if got := webhookAuthorized(r, c.secret); got != c.want {
			t.Errorf("%s header=%q secret=%q: got %v want %v", c.target, c.header, c.secret, got, c.want)
		}
	}
}
