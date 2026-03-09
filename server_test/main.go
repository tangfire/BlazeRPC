package main

import (
	"BlazeRPC/blazerpc"
	"BlazeRPC/codec/proto"
	"BlazeRPC/tracing"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type Arith int

func (t *Arith) Multiply(args *proto.Args, reply *proto.Reply) error {
	reply.C = args.A * args.B
	return nil
}

func (t *Arith) Sleep(args *proto.Args, reply *proto.Reply) error {
	time.Sleep(5 * time.Second)
	reply.C = args.A + args.B
	return nil
}

func main() {
	// 初始化Jaeger
	tracer, closer, err := tracing.InitJaeger("arith-server")
	if err != nil {
		log.Fatal("init jaeger error:", err)
	}
	defer closer.Close()
	_ = tracer

	server := blazerpc.NewServer()
	server.SetLimiter(10, 20)
	// 注册追踪拦截器
	server.Use(tracing.ServerTracingInterceptor())

	err = server.Register(new(Arith))
	if err != nil {
		log.Fatal("register error:", err)
	}

	etcdEndpoints := []string{"localhost:2379"}
	serviceAddr := "127.0.0.1:9999"
	ttl := int64(10)
	err = server.RegisterToEtcd(etcdEndpoints, serviceAddr, ttl)
	if err != nil {
		log.Fatal("etcd register error:", err)
	}

	lis, err := net.Listen("tcp", serviceAddr)
	if err != nil {
		log.Fatal("listen error:", err)
	}
	log.Printf("server started on %s", serviceAddr)

	// 优雅关闭信号处理
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("received shutdown signal")
		server.Shutdown()
	}()

	server.Accept(lis)
}
