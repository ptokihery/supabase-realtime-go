package lifecycle

import "time"

type Heartbeat struct {
	Interval time.Duration
	Send     func()
}

func (h *Heartbeat) Start() {
	t := time.NewTicker(h.Interval)
	go func() {
		for range t.C {
			h.Send()
		}
	}()
}
