package websocket

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

type WebSocketTransport struct {
	URL     string
	Headers http.Header
	conn    *websocket.Conn
	recv    chan []byte
	errc    chan error
}

var ErrNotConnected = errors.New("websocket not connected")

func New(url string, headers http.Header) *WebSocketTransport {
	return &WebSocketTransport{
		URL:     url,
		Headers: headers,
		recv:    make(chan []byte, 100),
		errc:    make(chan error, 1),
	}
}

func (w *WebSocketTransport) Connect() error {
	c, resp, err := websocket.DefaultDialer.Dial(w.URL, w.Headers)
	if err != nil {
		if resp == nil {
			return err
		}

		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		bodyStr := strings.TrimSpace(string(body))
		if bodyStr == "" {
			return fmt.Errorf("websocket dial: %w (status %s)", err, resp.Status)
		}
		return fmt.Errorf("websocket dial: %w (status %s, body %q)", err, resp.Status, bodyStr)
	}
	w.conn = c
	go func() {
		for {
			_, msg, err := w.conn.ReadMessage()
			if err != nil {
				select {
				case w.errc <- err:
				default:
				}
				close(w.recv)
				close(w.errc)
				return
			}
			w.recv <- msg
		}
	}()
	return nil
}

func (w *WebSocketTransport) Send(b []byte) error {
	if w.conn == nil {
		return ErrNotConnected
	}
	return w.conn.WriteMessage(websocket.TextMessage, b)
}

func (w *WebSocketTransport) Receive() (<-chan []byte, <-chan error, error) {
	return w.recv, w.errc, nil
}

func (w *WebSocketTransport) Close() error {
	if w.conn == nil {
		return nil
	}
	return w.conn.Close()
}
