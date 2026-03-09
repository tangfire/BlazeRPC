package codec

import (
	"encoding/json"
	"io"
	"log"
)

type JSONCodec struct {
	conn io.ReadWriteCloser
	enc  *json.Encoder
	dec  *json.Decoder
}

func NewJSONCodec(conn io.ReadWriteCloser) Codec {
	return &JSONCodec{
		conn: conn,
		enc:  json.NewEncoder(conn),
		dec:  json.NewDecoder(conn),
	}
}

func (c *JSONCodec) ReadHeader(h *Header) error {
	return c.dec.Decode(h)
}

func (c *JSONCodec) ReadBody(body interface{}) error {
	return c.dec.Decode(body)
}

func (c *JSONCodec) Write(h *Header, body interface{}) (err error) {
	defer func() {
		if err != nil {
			_ = c.Close()
		}
	}()
	if err := c.enc.Encode(h); err != nil {
		log.Println("rpc codec: json error encoding header:", err)
		return err
	}
	if err := c.enc.Encode(body); err != nil {
		log.Println("rpc codec: json error encoding body:", err)
		return err
	}
	return nil
}

func (c *JSONCodec) Close() error {
	return c.conn.Close()
}
