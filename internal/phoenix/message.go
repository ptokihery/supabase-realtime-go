package phoenix

import (
	"encoding/json"
	"fmt"
)

type Message struct {
	JoinRef string
	Ref     string
	Topic   string
	Event   string
	Payload interface{}
}

func (m Message) MarshalJSON() ([]byte, error) {
	type wire struct {
		JoinRef string      `json:"join_ref,omitempty"`
		Ref     string      `json:"ref,omitempty"`
		Topic   string      `json:"topic"`
		Event   string      `json:"event"`
		Payload interface{} `json:"payload"`
	}
	return json.Marshal(wire{
		JoinRef: m.JoinRef,
		Ref:     m.Ref,
		Topic:   m.Topic,
		Event:   m.Event,
		Payload: m.Payload,
	})
}

func (m *Message) UnmarshalJSON(b []byte) error {
	var arr []json.RawMessage
	if err := json.Unmarshal(b, &arr); err == nil && len(arr) == 5 {
		var err error
		if m.JoinRef, err = decodeString(arr[0]); err != nil {
			return fmt.Errorf("decode join_ref: %w", err)
		}
		if m.Ref, err = decodeString(arr[1]); err != nil {
			return fmt.Errorf("decode ref: %w", err)
		}
		if m.Topic, err = decodeString(arr[2]); err != nil {
			return fmt.Errorf("decode topic: %w", err)
		}
		if m.Event, err = decodeString(arr[3]); err != nil {
			return fmt.Errorf("decode event: %w", err)
		}
		var payload any
		if err := json.Unmarshal(arr[4], &payload); err != nil {
			return fmt.Errorf("decode payload: %w", err)
		}
		m.Payload = payload
		return nil
	}

	// Fallback: support object-shaped messages.
	var obj struct {
		JoinRef *string     `json:"join_ref"`
		Ref     *string     `json:"ref"`
		Topic   string      `json:"topic"`
		Event   string      `json:"event"`
		Payload interface{} `json:"payload"`
	}
	if err := json.Unmarshal(b, &obj); err != nil {
		return err
	}
	if obj.JoinRef != nil {
		m.JoinRef = *obj.JoinRef
	}
	if obj.Ref != nil {
		m.Ref = *obj.Ref
	}
	m.Topic = obj.Topic
	m.Event = obj.Event
	m.Payload = obj.Payload
	return nil
}

func decodeString(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}
