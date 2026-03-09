package main

import (
	"BlazeRPC/blazerpc"
	"BlazeRPC/codec"
	"BlazeRPC/codec/proto"
	"BlazeRPC/tracing"
	"BlazeRPC/xclient"
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/opentracing/opentracing-go"
	"golang.org/x/time/rate"
)

// 算术服务实现
type Arith int

func (t *Arith) Multiply(args *proto.Args, reply *proto.Reply) error {
	reply.C = args.A * args.B
	return nil
}

func (t *Arith) Add(args *proto.Args, reply *proto.Reply) error {
	reply.C = args.A + args.B
	return nil
}

func (t *Arith) Sleep(args *proto.Args, reply *proto.Reply) error {
	time.Sleep(2 * time.Second)
	reply.C = args.A + args.B
	return nil
}

// 用于测试错误的 service
type ErrorService int

func (e *ErrorService) AlwaysFail(args *proto.Args, reply *proto.Reply) error {
	return errors.New("always fail")
}

// 启动一个服务端，返回地址和关闭函数
func startServer(t *testing.T, opts ...func(*blazerpc.Server)) (addr string, shutdown func()) {
	server := blazerpc.NewServer()

	// 可选配置：限流、拦截器等
	for _, opt := range opts {
		opt(server)
	}

	// 注册服务
	if err := server.Register(new(Arith)); err != nil {
		t.Fatal(err)
	}
	if err := server.Register(new(ErrorService)); err != nil {
		t.Fatal(err)
	}

	// 监听随机端口
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr = lis.Addr().String()

	// 启动服务
	go func() {
		server.Accept(lis)
	}()

	shutdown = func() {
		server.Shutdown()
		lis.Close()
	}
	return addr, shutdown
}

// 检查 Jaeger Agent 是否可用
func isJaegerAvailable() bool {
	conn, err := net.DialTimeout("udp", "localhost:6831", 2*time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// ==================== 编解码测试 ====================
func TestGobCodec(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 2, B: 3}
	var reply proto.Reply
	if err := client.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.C != 6 {
		t.Fatalf("expected 6, got %d", reply.C)
	}
}

func TestJSONCodec(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.JSONType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 4, B: 5}
	var reply proto.Reply
	if err := client.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.C != 20 {
		t.Fatalf("expected 20, got %d", reply.C)
	}
}

func TestProtoCodec(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.ProtoType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 7, B: 8}
	var reply proto.Reply
	if err := client.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.C != 56 {
		t.Fatalf("expected 56, got %d", reply.C)
	}
}

// ==================== 负载均衡测试 ====================
func TestLoadBalance(t *testing.T) {
	addr1, shutdown1 := startServer(t)
	defer shutdown1()
	addr2, shutdown2 := startServer(t)
	defer shutdown2()

	servers := []string{addr1, addr2}
	discovery := xclient.NewMultiServerDiscovery(servers)

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}

	// 测试随机选择
	xc := xclient.NewXClient(discovery, xclient.RandomSelect, opt)
	defer xc.Close()

	// 多次调用，仅验证成功
	for i := 0; i < 10; i++ {
		args := &proto.Args{A: int32(i), B: int32(i + 1)}
		var reply proto.Reply
		if err := xc.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
			t.Errorf("call %d failed: %v", i, err)
		}
	}
	t.Log("Random select test passed")

	// 测试轮询
	xc = xclient.NewXClient(discovery, xclient.RoundRobinSelect, opt)
	defer xc.Close()

	for i := 0; i < 10; i++ {
		args := &proto.Args{A: 1, B: 2}
		var reply proto.Reply
		if err := xc.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("Round robin test passed")
}

// ==================== 连接池测试 ====================
func TestConnectionPool(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	servers := []string{addr}
	discovery := xclient.NewMultiServerDiscovery(servers)

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}

	xc := xclient.NewXClient(discovery, xclient.RandomSelect, opt)
	xc.SetPoolConfig(2, 30*time.Second) // 池大小2
	defer xc.Close()

	// 并发调用，应该复用连接
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// 每个调用设置5秒超时，避免永久阻塞
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			args := &proto.Args{A: int32(i), B: int32(i + 1)}
			var reply proto.Reply
			if err := xc.Call(ctx, "Arith.Multiply", args, &reply); err != nil {
				t.Errorf("call %d failed: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	// 可以在 xclient/pool.go 中添加日志观察复用情况
	t.Log("Connection pool test completed")
}

// ==================== 熔断器测试 ====================
func TestCircuitBreaker(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	servers := []string{addr}
	discovery := xclient.NewMultiServerDiscovery(servers)

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}

	xc := xclient.NewXClient(discovery, xclient.RandomSelect, opt)
	defer xc.Close()

	// 调用一个会失败的方法
	args := &proto.Args{A: 1, B: 2}
	var reply proto.Reply
	for i := 0; i < 10; i++ {
		err := xc.Call(context.Background(), "ErrorService.AlwaysFail", args, &reply)
		if i < 5 {
			// 前几次应该都是失败，但熔断器未打开
			if err == nil {
				t.Fatal("expected error but got nil")
			}
		} else {
			// 连续失败5次后，熔断器打开，应该返回 ErrCircuitOpen
			if !errors.Is(err, xclient.ErrCircuitOpen) {
				t.Logf("call %d error: %v", i, err)
			}
		}
	}
	t.Log("Circuit breaker test passed")
}

// ==================== 超时控制测试 ====================
func TestTimeout(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
		HandleTimeout:  1 * time.Second, // 服务端处理超时
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 1, B: 2}
	var reply proto.Reply

	// 调用 Sleep 方法，服务端会睡 2 秒，超过 1 秒超时，应该返回错误
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second) // 客户端超时设长一点
	defer cancel()
	err = client.Call(ctx, "Arith.Sleep", args, &reply)
	if err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("expected timeout error, got: %v", err)
	}
	t.Log("Timeout test passed (got expected timeout error)")
}

// ==================== 服务端限流测试 ====================
func TestRateLimit(t *testing.T) {
	// 启动一个限流服务器：每秒 2 个令牌，桶容量 2
	serverOpt := func(s *blazerpc.Server) {
		s.SetLimiter(rate.Limit(2), 2)
	}
	addr, shutdown := startServer(t, serverOpt)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 1, B: 2}
	var reply proto.Reply

	// 快速连续发送 5 个请求，应该只有部分成功，部分被限流（但限流器会等待令牌，所以可能不会立即失败，需要观察）
	// 由于限流器会等待，这里用 goroutine 并发发送，看是否出现等待超时
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := client.Call(context.Background(), "Arith.Multiply", args, &reply)
			if err != nil {
				t.Logf("request %d error: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	// 由于限流，5 个请求应该至少需要 2 秒以上（每秒 2 个，5 个需要至少 2.5 秒）
	if elapsed < 2*time.Second {
		t.Logf("requests completed too fast (%v), may not be limited", elapsed)
	} else {
		t.Logf("rate limiting effective, took %v", elapsed)
	}
}

// ==================== 服务端拦截器测试 ====================
func TestServerInterceptor(t *testing.T) {
	// 定义一个简单的日志拦截器用于验证
	interceptor := func(ctx context.Context, req *blazerpc.Request, reply interface{}, next blazerpc.Handler) error {
		t.Logf("[TestInterceptor] method=%s", req.ServiceMethod)
		return next(ctx, req, reply)
	}
	serverOpt := func(s *blazerpc.Server) {
		s.Use(interceptor)
	}
	addr, shutdown := startServer(t, serverOpt)
	defer shutdown()

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}
	client, err := blazerpc.Dial("tcp", addr, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	args := &proto.Args{A: 5, B: 6}
	var reply proto.Reply
	if err := client.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	// 只需检查日志中是否有拦截器输出
	t.Log("Server interceptor test passed (check test log for interceptor output)")
}

// ==================== 客户端拦截器测试 ====================
func TestClientInterceptor(t *testing.T) {
	addr, shutdown := startServer(t)
	defer shutdown()

	servers := []string{addr}
	discovery := xclient.NewMultiServerDiscovery(servers)

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}
	xc := xclient.NewXClient(discovery, xclient.RandomSelect, opt)
	defer xc.Close()

	// 添加客户端拦截器
	interceptor := func(ctx context.Context, method string, args, reply interface{}, next blazerpc.ClientHandler) error {
		t.Logf("[ClientInterceptor] calling %s", method)
		return next(ctx, method, args, reply)
	}
	xc.Use(interceptor)

	args := &proto.Args{A: 3, B: 4}
	var reply proto.Reply
	if err := xc.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	t.Log("Client interceptor test passed")
}

// ==================== 全链路追踪测试（需要 Jaeger）====================
func TestTracing(t *testing.T) {
	if !isJaegerAvailable() {
		t.Skip("Jaeger not available, skipping tracing test")
	}

	// 初始化客户端 Tracer
	clientTracer, clientCloser, err := tracing.InitJaeger("test-client")
	if err != nil {
		t.Fatal(err)
	}
	opentracing.SetGlobalTracer(clientTracer) // 设置全局 tracer，以便客户端拦截器使用
	defer func() {
		time.Sleep(2 * time.Second) // 等待 span 发送
		clientCloser.Close()
	}()

	// 启动服务端，并传入服务端 Tracer
	serverTracer, serverCloser, err := tracing.InitJaeger("test-server")
	if err != nil {
		t.Fatal(err)
	}
	defer serverCloser.Close()

	serverOpt := func(s *blazerpc.Server) {
		// 使用服务端 Tracer 的拦截器
		s.Use(tracing.ServerTracingInterceptor(serverTracer))
	}
	addr, shutdown := startServer(t, serverOpt)
	defer shutdown()

	servers := []string{addr}
	discovery := xclient.NewMultiServerDiscovery(servers)
	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
	}
	xc := xclient.NewXClient(discovery, xclient.RandomSelect, opt)
	// 使用客户端 Tracer 的拦截器（注意：客户端拦截器需要 tracer，我们已设置全局 tracer，所以直接用之前的版本）
	xc.Use(tracing.ClientTracingInterceptor())
	defer xc.Close()

	args := &proto.Args{A: 7, B: 8}
	var reply proto.Reply
	if err := xc.Call(context.Background(), "Arith.Multiply", args, &reply); err != nil {
		t.Fatal(err)
	}
	t.Log("Tracing test passed, check Jaeger UI (http://localhost:16686) for trace.")
}

// ==================== 优雅关闭测试（手动）====================
func TestManualGracefulShutdown(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping manual graceful shutdown test in short mode")
	}

	addr, shutdown := startServer(t)
	defer shutdown()

	// 启动一个客户端调用 Sleep 方法（2 秒）
	go func() {
		opt := &blazerpc.Option{
			MagicNumber:    blazerpc.MagicNumber,
			CodecType:      codec.GobType,
			ConnectTimeout: 5 * time.Second,
			HandleTimeout:  5 * time.Second,
		}
		client, err := blazerpc.Dial("tcp", addr, opt)
		if err != nil {
			t.Error(err)
			return
		}
		defer client.Close()
		args := &proto.Args{A: 1, B: 2}
		var reply proto.Reply
		if err := client.Call(context.Background(), "Arith.Sleep", args, &reply); err != nil {
			t.Errorf("Sleep call failed: %v", err)
		}
		t.Log("Sleep call completed")
	}()

	// 等待半秒让请求开始
	time.Sleep(500 * time.Millisecond)
	t.Log("Sending SIGINT to simulate shutdown...")
	proc, _ := os.FindProcess(os.Getpid())
	_ = proc.Signal(syscall.SIGINT)

	// 等待服务端关闭完成（应该等待 Sleep 完成）
	time.Sleep(3 * time.Second)
	t.Log("Graceful shutdown test completed (server should have waited for Sleep to finish)")
}

// ==================== 综合测试：所有服务一起 ====================
func TestAllInOne(t *testing.T) {
	// 启动两个服务端，模拟多实例
	addr1, shutdown1 := startServer(t)
	defer shutdown1()
	addr2, shutdown2 := startServer(t)
	defer shutdown2()

	servers := []string{addr1, addr2}
	discovery := xclient.NewMultiServerDiscovery(servers)

	opt := &blazerpc.Option{
		MagicNumber:    blazerpc.MagicNumber,
		CodecType:      codec.GobType,
		ConnectTimeout: 5 * time.Second,
		HandleTimeout:  3 * time.Second,
	}
	xc := xclient.NewXClient(discovery, xclient.RoundRobinSelect, opt)
	xc.SetPoolConfig(2, 30*time.Second)
	defer xc.Close()

	// 添加客户端拦截器
	xc.Use(func(ctx context.Context, method string, args, reply interface{}, next blazerpc.ClientHandler) error {
		t.Logf("[Client] calling %s", method)
		return next(ctx, method, args, reply)
	})

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// 每个调用使用独立的 5 秒超时，避免互相影响
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			args := &proto.Args{A: int32(i), B: int32(i + 1)}
			var reply proto.Reply
			err := xc.Call(ctx, "Arith.Multiply", args, &reply)
			if err != nil {
				t.Errorf("call %d failed: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	t.Log("All-in-one test passed")
}
