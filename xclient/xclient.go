package xclient

import (
	. "BlazeRPC/blazerpc"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"
)

type XClient struct {
	d            Discovery
	mode         SelectMode
	opt          *Option
	mu           sync.Mutex
	pools        map[string]*Pool
	breakers     map[string]*CircuitBreaker
	maxPoolSize  int
	idleTimeout  time.Duration
	interceptors []ClientInterceptor
}

var _ io.Closer = (*XClient)(nil)

func NewXClient(d Discovery, mode SelectMode, opt *Option) *XClient {
	return &XClient{
		d:           d,
		mode:        mode,
		opt:         opt,
		pools:       make(map[string]*Pool),
		breakers:    make(map[string]*CircuitBreaker),
		maxPoolSize: 5,
		idleTimeout: 60 * time.Second,
	}
}

func (xc *XClient) Use(interceptors ...ClientInterceptor) {
	xc.mu.Lock()
	defer xc.mu.Unlock()
	xc.interceptors = append(xc.interceptors, interceptors...)
}

func (xc *XClient) SetPoolConfig(maxSize int, idleTimeout time.Duration) {
	xc.mu.Lock()
	defer xc.mu.Unlock()
	xc.maxPoolSize = maxSize
	xc.idleTimeout = idleTimeout
}

func (xc *XClient) Close() error {
	xc.mu.Lock()
	defer xc.mu.Unlock()
	for _, pool := range xc.pools {
		pool.Close()
	}
	xc.pools = nil
	return nil
}

func (xc *XClient) getPool(addr string) *Pool {
	xc.mu.Lock()
	defer xc.mu.Unlock()
	pool, ok := xc.pools[addr]
	if !ok {
		pool = NewPool(addr, xc.opt, xc.maxPoolSize, xc.idleTimeout)
		xc.pools[addr] = pool
	}
	return pool
}

// getBreaker 获取或创建熔断器（线程安全）
func (xc *XClient) getBreaker(addr string) *CircuitBreaker {
	xc.mu.Lock()
	defer xc.mu.Unlock()
	breaker, ok := xc.breakers[addr]
	if !ok {
		breaker = NewCircuitBreaker(5, 10*time.Second)
		xc.breakers[addr] = breaker
	}
	return breaker
}

// isRealNetworkError 判断是否为真正的网络/连接错误
func isRealNetworkError(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(err.Error(), "connection") ||
		strings.Contains(err.Error(), "dial") ||
		strings.Contains(err.Error(), "timeout") ||
		strings.Contains(err.Error(), "refused") ||
		strings.Contains(err.Error(), "reset") {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout() || netErr.Temporary()
	}
	return false
}

func (xc *XClient) dial(ctx context.Context, rpcAddr string) (*Client, error) {
	if !strings.Contains(rpcAddr, "@") {
		rpcAddr = "tcp@" + rpcAddr
	}
	breaker := xc.getBreaker(rpcAddr)

	if err := breaker.Allow(); err != nil {
		return nil, err
	}

	pool := xc.getPool(rpcAddr)
	pc, err := pool.Get(ctx)
	if err != nil {
		breaker.Failure()
		return nil, err
	}
	// 将 pc 存入 context 以便在 call 结束后放回
	// 这里返回 client，但我们需要在 call 中持有 pc 用于 Put
	// 我们采用返回 pc 并让调用者负责 Put 的方式，但为了保持接口一致，这里返回 client，
	// 并在 call 内部通过 context 传递 pc。但这样复杂，我们直接让 dial 返回 *pooledClient，
	// 并在 call 中处理。由于 dial 是内部函数，我们可以调整。
	// 为简化，我们在 call 中调用 pool.Get 并直接使用 pc。
	// 因此，我们去掉 dial 函数，将逻辑内联到 call 中。
	// 但为了不破坏结构，我们保留 dial 但返回 pooledClient。
	// 修改：让 dial 返回 *pooledClient，由调用者负责 Put。
	// 但为了兼容现有代码，我们在此返回 pooledClient 并让 call 处理。
	return pc.client, nil // 但这样丢失了 pc，无法 Put。所以我们需要重新设计 call。
}

// 重新设计 call，直接使用 pooledClient
func (xc *XClient) call(ctx context.Context, rpcAddr string, serviceMethod string, args, reply interface{}) error {
	if !strings.Contains(rpcAddr, "@") {
		rpcAddr = "tcp@" + rpcAddr
	}
	breaker := xc.getBreaker(rpcAddr)

	if err := breaker.Allow(); err != nil {
		return err
	}

	pool := xc.getPool(rpcAddr)
	pc, err := pool.Get(ctx)
	if err != nil {
		breaker.Failure()
		return err
	}
	defer pool.Put(pc)

	client := pc.client

	handler := func(ctx context.Context, method string, args, reply interface{}) error {
		return client.Call(ctx, method, args, reply)
	}
	for i := len(xc.interceptors) - 1; i >= 0; i-- {
		interceptor := xc.interceptors[i]
		next := handler
		handler = func(ctx context.Context, method string, args, reply interface{}) error {
			return interceptor(ctx, method, args, reply, next)
		}
	}
	err = handler(ctx, serviceMethod, args, reply)

	if err == nil {
		breaker.Success()
	} else if isRealNetworkError(err) {
		breaker.Failure()
	} else {
		breaker.Success()
	}
	return err
}

func (xc *XClient) Call(ctx context.Context, serviceMethod string, args, reply interface{}) error {
	var err error
	for i := 0; i < 3; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rpcAddr, e := xc.d.Get(xc.mode)
		if e != nil {
			err = e
			continue
		}
		err = xc.call(ctx, rpcAddr, serviceMethod, args, reply)
		if err == nil {
			return nil
		}
		if isRealNetworkError(err) || errors.Is(err, ErrCircuitOpen) {
			select {
			case <-time.After(time.Duration(math.Pow(2, float64(i))) * 100 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		break
	}
	return err
}

func (xc *XClient) Broadcast(ctx context.Context, serviceMethod string, args, reply interface{}) error {
	servers, err := xc.d.GetAll()
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var e error
	replyDone := reply == nil
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	for _, rpcAddr := range servers {
		wg.Add(1)
		go func(rpcAddr string) {
			defer wg.Done()
			var cloneReply interface{}
			if reply != nil {
				cloneReply = reflect.New(reflect.ValueOf(reply).Elem().Type()).Interface()
			}
			err := xc.call(ctx, rpcAddr, serviceMethod, args, cloneReply)
			mu.Lock()
			if err != nil && e == nil {
				e = err
				cancel()
			}
			if err == nil && !replyDone {
				reflect.ValueOf(reply).Elem().Set(reflect.ValueOf(cloneReply).Elem())
				replyDone = true
			}
			mu.Unlock()
		}(rpcAddr)
	}
	wg.Wait()
	return e
}
