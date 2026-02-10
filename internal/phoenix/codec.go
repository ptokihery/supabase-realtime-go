package phoenix

import "encoding/json"

func Encode(msg Message) ([]byte, error) {
	return json.Marshal(msg)
}

func Decode(b []byte) (Message, error) {
	var m Message
	err := json.Unmarshal(b, &m)
	return m, err
}
