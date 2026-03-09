package main

import (
	"BlazeRPC/blazerpc"
	"BlazeRPC/codec"
	"BlazeRPC/codec/proto"
	"BlazeRPC/xclient"
	"context"
	"log"
	"sync"
	"time"
)

func main() {
	// 创建 etcd 发现
	// 创建 etcd 发现
	d, err := xclient.NewEtcdDiscovery([]string{"localhost:2379"}, "/geerpc/", 5*time.Second)
	if err != nil {
		log.Fatal("etcd discovery error:", err)
	}
	defer d.Close()

	// 测试不同负载均衡模式
	modes := []xclient.SelectMode{
		xclient.RandomSelect,
		xclient.RoundRobinSelect,
	}

	for _, mode := range modes {
		log.Printf("===== Testing mode: %v =====", mode)
		testClient(d, mode)
		time.Sleep(1 * time.Second)
	}

	// 测试熔断和重试（故意调用一个不存在的方法）
	log.Println("===== Testing circuit breaker and retry =====")
	testCircuitBreaker(d)
}

// testClient 使用指定的负载均衡模式发起多次调用
func testClient(d xclient.Discovery, mode xclient.SelectMode) {
	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.ProtoType, // 使用 Protobuf 编解码
		ConnectTimeout: 5 * time.Second,
		HandleTimeout:  3 * time.Second,
	}
	xc := xclient.NewXClient(d, mode, opt)
	defer xc.Close()

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			args := &proto.Args{A: int32(i), B: int32(i + 1)}
			var reply proto.Reply
			err := xc.Call(context.Background(), "Arith.Multiply", args, &reply)
			if err != nil {
				log.Printf("call failed: %v", err)
			} else {
				log.Printf("call success: %d * %d = %d", args.A, args.B, reply.C)
			}
		}(i)
	}
	wg.Wait()
}

// testCircuitBreaker 测试熔断和重试机制
func testCircuitBreaker(d xclient.Discovery) {
	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.ProtoType,
		ConnectTimeout: 5 * time.Second,
		HandleTimeout:  2 * time.Second,
	}
	xc := xclient.NewXClient(d, xclient.RandomSelect, opt)
	defer xc.Close()

	// 连续调用一个不存在的方法，触发熔断
	for i := 0; i < 10; i++ {
		args := &proto.Args{A: 1, B: 2}
		var reply proto.Reply
		err := xc.Call(context.Background(), "Arith.NonExistentMethod", args, &reply)
		if err != nil {
			log.Printf("call error (expected): %v", err)
		} else {
			log.Printf("unexpected success: %v", reply)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
