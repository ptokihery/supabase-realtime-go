package realtime

import (
	"net/url"
	"testing"

	"github.com/ptokihery/supabase-realtime-go/internal/dispatcher"
	"github.com/ptokihery/supabase-realtime-go/internal/phoenix"
)

func TestBuildRealtimeWebSocketURL(t *testing.T) {
	got, err := buildRealtimeWebSocketURL("https://example.supabase.co", "key")
	if err != nil {
		t.Fatalf("build url: %v", err)
	}
	u, err := url.Parse(got)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	if u.Scheme != "wss" {
		t.Fatalf("expected wss scheme, got %q", u.Scheme)
	}
	if u.Path != "/realtime/v1/websocket" {
		t.Fatalf("unexpected path: %q", u.Path)
	}
	q := u.Query()
	if q.Get("apikey") != "key" {
		t.Fatalf("missing apikey query param")
	}
	if q.Get("vsn") != "1.0.0" {
		t.Fatalf("missing vsn query param")
	}
}

func TestChannelPostgresChangesPayload(t *testing.T) {
	c := &Client{dispatcher: dispatcher.New()}
	ch := NewChannel("realtime:public:items", c)

	var insert map[string]any
	ch.OnInsert(func(row map[string]any) {
		insert = row
	})

	c.dispatcher.Dispatch(phoenix.Message{
		Topic: "realtime:public:items",
		Event: "postgres_changes",
		Payload: map[string]any{
			"type":   "INSERT",
			"record": map[string]any{"id": 1},
		},
	})

	if insert == nil {
		t.Fatalf("expected insert callback")
	}
	if insert["id"] != 1 {
		t.Fatalf("unexpected insert payload: %#v", insert)
	}
}

func TestChannelPhxReplyOnSubscribe(t *testing.T) {
	c := &Client{dispatcher: dispatcher.New()}
	ch := NewChannel("realtime:public:items", c)

	ch.mu.Lock()
	ch.joinRef = "1"
	ch.mu.Unlock()

	var gotStatus string
	ch.OnSubscribe(func(status string, response map[string]any) {
		gotStatus = status
	})

	c.dispatcher.Dispatch(phoenix.Message{
		Topic: "realtime:public:items",
		Event: "phx_reply",
		Ref:   "1",
		Payload: map[string]any{
			"status":   "ok",
			"response": map[string]any{"foo": "bar"},
		},
	})

	if gotStatus != "ok" {
		t.Fatalf("expected ok status, got %q", gotStatus)
	}
}

func TestChannelPostgresChangesNestedData(t *testing.T) {
	c := &Client{dispatcher: dispatcher.New()}
	ch := NewChannel("realtime:public:items", c)

	var insert map[string]any
	ch.OnInsert(func(row map[string]any) {
		insert = row
	})

	c.dispatcher.Dispatch(phoenix.Message{
		Topic: "realtime:public:items",
		Event: "postgres_changes",
		Payload: map[string]any{
			"data": map[string]any{
				"eventType": "INSERT",
				"new":       map[string]any{"id": 2},
			},
		},
	})

	if insert == nil {
		t.Fatalf("expected insert callback")
	}
	if insert["id"] != 2 {
		t.Fatalf("unexpected insert payload: %#v", insert)
	}
}
