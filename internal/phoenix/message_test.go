package phoenix

import (
	"reflect"
	"testing"
)

func TestMessageEncodeDecode(t *testing.T) {
	msg := Message{
		JoinRef: "1",
		Ref:     "2",
		Topic:   "realtime:public:items",
		Event:   "phx_join",
		Payload: map[string]any{
			"config": map[string]any{
				"postgres_changes": []any{
					map[string]any{"event": "*", "schema": "public", "table": "items"},
				},
			},
			"access_token": "token",
		},
	}

	b, err := Encode(msg)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	got, err := Decode(b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if got.JoinRef != msg.JoinRef || got.Ref != msg.Ref || got.Topic != msg.Topic || got.Event != msg.Event {
		t.Fatalf("unexpected header fields: %#v", got)
	}
	if !reflect.DeepEqual(got.Payload, msg.Payload) {
		t.Fatalf("payload mismatch: %#v", got.Payload)
	}
}

func TestMessageDecodeArray(t *testing.T) {
	raw := []byte(`[null,"3","realtime:public:items","postgres_changes",{"type":"INSERT","record":{"id":1}}]`)
	got, err := Decode(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Ref != "3" {
		t.Fatalf("expected ref 3, got %q", got.Ref)
	}
	if got.Topic != "realtime:public:items" || got.Event != "postgres_changes" {
		t.Fatalf("unexpected topic/event: %#v", got)
	}
	payload, ok := got.Payload.(map[string]any)
	if !ok {
		t.Fatalf("payload type: %T", got.Payload)
	}
	if payload["type"] != "INSERT" {
		t.Fatalf("payload type mismatch: %#v", payload)
	}
}
