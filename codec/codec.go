package codec

import (
	"io"
)

type Header struct {
	ServiceMethod string
	Seq           uint64
	Error         string
	Metadata      map[string]string // 新增，用于传递追踪等元数据
}

type Codec interface {
	io.Closer
	ReadHeader(*Header) error
	ReadBody(interface{}) error
	Write(*Header, interface{}) error
}

type NewCodecFunc func(io.ReadWriteCloser) Codec

type Type string

const (
	GobType   Type = "application/gob"
	JSONType  Type = "application/json"
	ProtoType Type = "application/protobuf"
)

var NewCodecFuncMap map[Type]NewCodecFunc

func init() {
	NewCodecFuncMap = make(map[Type]NewCodecFunc)
	NewCodecFuncMap[GobType] = NewGobCodec
	NewCodecFuncMap[JSONType] = NewJSONCodec
	NewCodecFuncMap[ProtoType] = NewProtoCodec
}
