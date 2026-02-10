package dispatcher

import "github.com/ptokihery/supabase-realtime-go/internal/phoenix"

type Dispatcher struct {
	handlers map[string][]func(phoenix.Message)
}

func New() *Dispatcher {
	return &Dispatcher{handlers: map[string][]func(phoenix.Message){}}
}

func (d *Dispatcher) On(topic string, fn func(phoenix.Message)) {
	d.handlers[topic] = append(d.handlers[topic], fn)
}

func (d *Dispatcher) Dispatch(msg phoenix.Message) {
	for _, h := range d.handlers[msg.Topic] {
		h(msg)
	}
}
