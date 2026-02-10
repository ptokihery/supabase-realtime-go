package realtime

import (
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ptokihery/supabase-realtime-go/internal/dispatcher"
	"github.com/ptokihery/supabase-realtime-go/internal/phoenix"
	"github.com/ptokihery/supabase-realtime-go/internal/transport/websocket"
)

// Client manages a single realtime WebSocket connection.
type Client struct {
	socket     *websocket.WebSocketTransport
	dispatcher *dispatcher.Dispatcher
	ref        int
	sendBuffer [][]byte
	connected  bool

	accessToken       string
	heartbeatInterval time.Duration
	heartbeatStop     chan struct{}
	logf              func(string, ...any)
	logMessages       bool

	mu sync.Mutex
}

// Config configures the realtime client.
type Config struct {
	// URL is the Supabase project base URL, e.g. https://<project>.supabase.co.
	URL string
	// ApiKey is the Supabase anon or service role key.
	ApiKey string
	// JWT is an optional user JWT used for RLS policies. If empty, ApiKey is used.
	JWT string
	// HeartbeatInterval configures the Phoenix heartbeat interval.
	HeartbeatInterval time.Duration
	// Logf is an optional logger (printf-style).
	Logf func(string, ...any)
	// LogMessages logs every inbound message when true.
	LogMessages bool
}

// NewClient creates a realtime client with the provided config.
func NewClient(cfg Config) *Client {
	h := http.Header{}
	h.Set("apikey", cfg.ApiKey)
	accessToken := cfg.JWT
	if accessToken == "" {
		accessToken = cfg.ApiKey
	}
	if accessToken != "" {
		h.Set("Authorization", "Bearer "+accessToken)
	}
	wsURL, err := buildRealtimeWebSocketURL(cfg.URL, cfg.ApiKey)
	if err != nil {
		wsURL = cfg.URL
	}
	ws := websocket.New(wsURL, h)

	heartbeatInterval := cfg.HeartbeatInterval
	if heartbeatInterval == 0 {
		heartbeatInterval = 30 * time.Second
	}

	return &Client{
		socket:            ws,
		dispatcher:        dispatcher.New(),
		accessToken:       accessToken,
		heartbeatInterval: heartbeatInterval,
		logf:              cfg.Logf,
		logMessages:       cfg.LogMessages,
	}
}

func buildRealtimeWebSocketURL(base, apiKey string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}

	trimmed := strings.TrimSuffix(u.Path, "/")
	switch {
	case strings.HasSuffix(trimmed, "/realtime/v1/websocket"):
		u.Path = trimmed
	case strings.HasSuffix(trimmed, "/realtime/v1"):
		u.Path = trimmed + "/websocket"
	default:
		u.Path = path.Join(u.Path, "realtime", "v1", "websocket")
	}

	q := u.Query()
	if apiKey != "" {
		q.Set("apikey", apiKey)
	}
	q.Set("vsn", "1.0.0")
	u.RawQuery = q.Encode()

	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}

	return u.String(), nil
}

// Connect establishes the WebSocket connection and starts the heartbeat.
func (c *Client) Connect() error {
	if err := c.socket.Connect(); err != nil {
		return err
	}

	c.mu.Lock()
	c.connected = true
	buffer := c.sendBuffer
	c.sendBuffer = nil
	c.mu.Unlock()

	// flush buffer
	for _, msg := range buffer {
		_ = c.socket.Send(msg)
	}

	recv, errc, _ := c.socket.Receive()
	go func() {
		for err := range errc {
			if c.logf != nil {
				c.logf("realtime read error: %v", err)
			}
		}
	}()
	go func() {
		for msg := range recv {
			m, err := phoenix.Decode(msg)
			if err != nil {
				if c.logf != nil {
					c.logf("realtime decode error: %v", err)
				}
				continue
			}
			if c.logf != nil && c.logMessages {
				c.logf("realtime recv topic=%s event=%s ref=%s", m.Topic, m.Event, m.Ref)
			}
			c.dispatcher.Dispatch(m)
		}
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
		c.stopHeartbeat()
		if c.logf != nil {
			c.logf("realtime disconnected")
		}
	}()

	c.startHeartbeat()
	if c.logf != nil {
		c.logf("realtime connected")
	}
	return nil
}

// Close terminates the WebSocket connection and stops the heartbeat.
func (c *Client) Close() error {
	c.stopHeartbeat()
	c.mu.Lock()
	c.connected = false
	c.mu.Unlock()
	if c.socket == nil {
		return nil
	}
	return c.socket.Close()
}

func (c *Client) nextRef() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ref++
	return strconv.Itoa(c.ref)
}

// Send emits a message on the socket.
func (c *Client) Send(topic, event string, payload any) {
	_ = c.SendWithRef(topic, event, payload)
}

// SendWithRef emits a message and returns its reference.
func (c *Client) SendWithRef(topic, event string, payload any) string {
	ref := c.nextRef()
	joinRef := ""
	if event == "phx_join" {
		joinRef = ref
	}
	m := phoenix.Message{
		JoinRef: joinRef,
		Topic:   topic,
		Event:   event,
		Payload: payload,
		Ref:     ref,
	}

	b, _ := phoenix.Encode(m)

	c.mu.Lock()
	if !c.connected {
		c.sendBuffer = append(c.sendBuffer, b)
		c.mu.Unlock()
		return ref
	}
	c.mu.Unlock()

	_ = c.socket.Send(b)
	return ref
}

// Channel creates a channel for a given topic.
func (c *Client) Channel(topic string) *Channel {
	return NewChannel("realtime:"+topic, c)
}

func (c *Client) startHeartbeat() {
	c.mu.Lock()
	if c.heartbeatStop != nil {
		close(c.heartbeatStop)
	}
	if c.heartbeatInterval <= 0 {
		c.heartbeatStop = nil
		c.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	c.heartbeatStop = stop
	c.mu.Unlock()

	ticker := time.NewTicker(c.heartbeatInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.Send("phoenix", "heartbeat", map[string]any{})
			case <-stop:
				return
			}
		}
	}()
}

func (c *Client) stopHeartbeat() {
	c.mu.Lock()
	stop := c.heartbeatStop
	c.heartbeatStop = nil
	c.mu.Unlock()
	if stop == nil {
		return
	}
	close(stop)
}
