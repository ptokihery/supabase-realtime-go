package transport

type Transport interface {
	Connect() error
	Close() error
	Send([]byte) error
	Receive() (<-chan []byte, <-chan error, error)
}
