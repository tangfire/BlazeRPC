package main

import (
	"BlazeRPC/blazerpc"
	"BlazeRPC/codec"
	"BlazeRPC/codec/proto"
	"context"
	"log"
	"testing"
	"time"
)

func TestProtobufClient(t *testing.T) {
	// 使用 protobuf 选项连接服务端
	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.ProtoType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", "127.0.0.1:9999", opt)
	if err != nil {
		t.Fatal("dial error:", err)
	}
	defer client.Close()

	args := &proto.Args{A: 3, B: 4}
	var reply proto.Reply
	err = client.Call(context.Background(), "Arith.Multiply", args, &reply)
	if err != nil {
		t.Fatal("call error:", err)
	}
	if reply.C != 12 {
		t.Fatalf("expected 12, got %d", reply.C)
	}
	log.Printf("reply: %d", reply.C)
}
