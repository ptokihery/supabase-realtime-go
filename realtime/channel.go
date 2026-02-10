package realtime

import (
	"strings"
	"sync"

	"github.com/ptokihery/supabase-realtime-go/internal/phoenix"
)

// Channel represents a realtime topic subscription.
type Channel struct {
	topic  string
	client *Client

	joinRef string

	onInsert    func(map[string]any)
	onUpdate    func(map[string]any)
	onDelete    func(map[string]any)
	onSubscribe func(status string, response map[string]any)
	onPostgres  func(payload map[string]any)

	mu sync.RWMutex
}

// NewChannel creates a channel bound to a client.
func NewChannel(topic string, c *Client) *Channel {
	ch := &Channel{topic: topic, client: c}

	c.dispatcher.On(topic, func(msg phoenix.Message) {
		switch msg.Event {
		case "postgres_changes":
			payload, ok := msg.Payload.(map[string]any)
			if !ok {
				if ch.client.logf != nil && ch.client.logMessages {
					ch.client.logf("realtime postgres_changes: unexpected payload type %T", msg.Payload)
				}
				return
			}

			ch.mu.RLock()
			onPostgres := ch.onPostgres
			ch.mu.RUnlock()
			if onPostgres != nil {
				onPostgres(payload)
			}

			data := normalizePayload(payload)
			eventType := getEventType(data)
			if eventType == "" {
				if ch.client.logf != nil && ch.client.logMessages {
					ch.client.logf("realtime postgres_changes: missing event type payload=%v", payload)
				}
				return
			}
			switch strings.ToUpper(eventType) {
			case "INSERT":
				if row := getMapAny(data, "new", "record", "new_record"); row != nil {
					ch.mu.RLock()
					fn := ch.onInsert
					ch.mu.RUnlock()
					if fn != nil {
						fn(row)
					}
				}
			case "UPDATE":
				if row := getMapAny(data, "new", "record", "new_record"); row != nil {
					ch.mu.RLock()
					fn := ch.onUpdate
					ch.mu.RUnlock()
					if fn != nil {
						fn(row)
					}
				}
			case "DELETE":
				if row := getMapAny(data, "old", "old_record", "record"); row != nil {
					ch.mu.RLock()
					fn := ch.onDelete
					ch.mu.RUnlock()
					if fn != nil {
						fn(row)
					}
				}
			}
		case "phx_reply":
			ch.mu.RLock()
			joinRef := ch.joinRef
			fn := ch.onSubscribe
			ch.mu.RUnlock()
			if joinRef == "" || msg.Ref != joinRef {
				return
			}
			payload, ok := msg.Payload.(map[string]any)
			if !ok {
				return
			}
			status, _ := payload["status"].(string)
			response, _ := payload["response"].(map[string]any)
			if fn != nil {
				fn(status, response)
			}
			if ch.client.logf != nil {
				ch.client.logf("realtime joined topic=%s status=%s", ch.topic, status)
			}
		case "phx_error":
			if ch.client.logf != nil {
				ch.client.logf("realtime channel error topic=%s", ch.topic)
			}
		case "phx_close":
			if ch.client.logf != nil {
				ch.client.logf("realtime channel closed topic=%s", ch.topic)
			}
		}
	})

	return ch
}

// Subscribe joins the channel and starts listening for changes.
func (c *Channel) Subscribe(schema, table string) {
	payload := map[string]any{
		"config": map[string]any{
			"broadcast": map[string]any{
				"ack":  false,
				"self": false,
			},
			"presence": map[string]any{
				"key": "",
			},
			"postgres_changes": []map[string]string{
				{"event": "*", "schema": schema, "table": table},
			},
		},
	}
	if c.client.accessToken != "" {
		payload["access_token"] = c.client.accessToken
	}
	ref := c.client.SendWithRef(c.topic, "phx_join", payload)
	c.mu.Lock()
	c.joinRef = ref
	c.mu.Unlock()
	if c.client.logf != nil {
		c.client.logf("realtime joining topic=%s ref=%s", c.topic, ref)
	}
}

// OnInsert registers a callback for INSERT events.
func (c *Channel) OnInsert(fn func(map[string]any)) {
	c.mu.Lock()
	c.onInsert = fn
	c.mu.Unlock()
}

// OnUpdate registers a callback for UPDATE events.
func (c *Channel) OnUpdate(fn func(map[string]any)) {
	c.mu.Lock()
	c.onUpdate = fn
	c.mu.Unlock()
}

// OnDelete registers a callback for DELETE events.
func (c *Channel) OnDelete(fn func(map[string]any)) {
	c.mu.Lock()
	c.onDelete = fn
	c.mu.Unlock()
}

// OnSubscribe registers a callback for join replies.
func (c *Channel) OnSubscribe(fn func(status string, response map[string]any)) {
	c.mu.Lock()
	c.onSubscribe = fn
	c.mu.Unlock()
}

// OnPostgresChanges registers a callback for raw postgres_changes payloads.
func (c *Channel) OnPostgresChanges(fn func(payload map[string]any)) {
	c.mu.Lock()
	c.onPostgres = fn
	c.mu.Unlock()
}

func getEventType(payload map[string]any) string {
	if v, ok := payload["eventType"].(string); ok {
		return v
	}
	if v, ok := payload["type"].(string); ok {
		return v
	}
	if v, ok := payload["event"].(string); ok {
		return v
	}
	if v, ok := payload["event_type"].(string); ok {
		return v
	}
	return ""
}

func normalizePayload(payload map[string]any) map[string]any {
	if v, ok := payload["data"].(map[string]any); ok {
		return v
	}
	if v, ok := payload["payload"].(map[string]any); ok {
		return v
	}
	return payload
}

func getMapAny(payload map[string]any, keys ...string) map[string]any {
	for _, key := range keys {
		if v, ok := payload[key].(map[string]any); ok {
			return v
		}
	}
	return nil
}
