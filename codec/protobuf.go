package codec

import (
	"BlazeRPC/codec/codecproto"
	"encoding/binary"
	"io"
	"log"

	"google.golang.org/protobuf/proto"
)

type ProtoCodec struct {
	conn io.ReadWriteCloser
}

func NewProtoCodec(conn io.ReadWriteCloser) Codec {
	return &ProtoCodec{conn: conn}
}

func (c *ProtoCodec) ReadHeader(h *Header) error {
	var pbHeader codecproto.Header
	if err := c.readProto(&pbHeader); err != nil {
		return err
	}
	h.ServiceMethod = pbHeader.ServiceMethod
	h.Seq = pbHeader.Seq
	h.Error = pbHeader.Error
	if pbHeader.Metadata != nil {
		h.Metadata = pbHeader.Metadata
	} else {
		h.Metadata = make(map[string]string)
	}
	return nil
}

func (c *ProtoCodec) ReadBody(body interface{}) error {
	msg, ok := body.(proto.Message)
	if !ok {
		log.Println("rpc codec: body does not implement proto.Message")
	}
	return c.readProto(msg)
}

func (c *ProtoCodec) Write(h *Header, body interface{}) error {
	pbHeader := &codecproto.Header{
		ServiceMethod: h.ServiceMethod,
		Seq:           h.Seq,
		Error:         h.Error,
		Metadata:      h.Metadata,
	}
	if err := c.writeProto(pbHeader); err != nil {
		return err
	}
	if body != nil {
		msg, ok := body.(proto.Message)
		if !ok {
			log.Println("rpc codec: body does not implement proto.Message")
		}
		if err := c.writeProto(msg); err != nil {
			return err
		}
	}
	return nil
}

// readProto 读取一个完整的 protobuf 消息（长度前缀 + 数据）
func (c *ProtoCodec) readProto(msg proto.Message) error {
	var length uint32
	if err := binary.Read(c.conn, binary.BigEndian, &length); err != nil {
		return err
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(c.conn, data); err != nil {
		return err
	}
	return proto.Unmarshal(data, msg)
}

// writeProto 写入一个完整的 protobuf 消息（长度前缀 + 数据）
func (c *ProtoCodec) writeProto(msg proto.Message) error {
	data, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	// 写入长度
	if err := binary.Write(c.conn, binary.BigEndian, uint32(len(data))); err != nil {
		return err
	}
	// 写入数据
	_, err = c.conn.Write(data)
	return err
}

func (c *ProtoCodec) Close() error {
	return c.conn.Close()
}
