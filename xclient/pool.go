package xclient

import (
	"BlazeRPC/blazerpc"
	"context"
	"net"
	"strings"
	"sync"
	"time"
)

// pooledClient 包装真实 client，用于标记正在使用
type pooledClient struct {
	client *blazerpc.Client
}

// Pool 管理到同一个后端的多个连接，严格限制最大连接数
type Pool struct {
	addr        string
	opt         *blazerpc.Option
	maxSize     int
	idleTimeout time.Duration
	mu          sync.Mutex
	clients     chan *pooledClient
	numConn     int // 当前已创建的总连接数（包括空闲和正在使用的）
}

func NewPool(addr string, opt *blazerpc.Option, maxSize int, idleTimeout time.Duration) *Pool {
	return &Pool{
		addr:        addr,
		opt:         opt,
		maxSize:     maxSize,
		idleTimeout: idleTimeout,
		clients:     make(chan *pooledClient, maxSize),
		numConn:     0,
	}
}

// Get 从池中获取一个包装的 client，如果没有可用且未达到上限则新建
func (p *Pool) Get(ctx context.Context) (*pooledClient, error) {
	// 先尝试从空闲队列获取
	select {
	case pc := <-p.clients:
		if pc.client.IsAvailable() {
			return pc, nil
		}
		// 连接不可用，丢弃并减少计数
		p.mu.Lock()
		p.numConn--
		p.mu.Unlock()
		_ = pc.client.Close()
	default:
	}

	// 检查是否达到上限
	p.mu.Lock()
	if p.numConn >= p.maxSize {
		// 已满，阻塞等待空闲连接
		p.mu.Unlock()
		select {
		case pc := <-p.clients:
			if pc.client.IsAvailable() {
				return pc, nil
			}
			// 不可用，丢弃并递归重试（理论上不会发生）
			p.mu.Lock()
			p.numConn--
			p.mu.Unlock()
			_ = pc.client.Close()
			return p.Get(ctx)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	// 未满，允许新建连接
	p.numConn++
	p.mu.Unlock()

	client, err := p.dialContext(ctx)
	if err != nil {
		p.mu.Lock()
		p.numConn--
		p.mu.Unlock()
		return nil, err
	}
	return &pooledClient{client: client}, nil
}

// dialContext 根据地址和协议建立连接
func (p *Pool) dialContext(ctx context.Context) (*blazerpc.Client, error) {
	parts := strings.Split(p.addr, "@")
	if len(parts) != 2 {
		return nil, net.UnknownNetworkError("invalid address format: " + p.addr)
	}
	protocol, addr := parts[0], parts[1]

	dialer := net.Dialer{Timeout: p.opt.ConnectTimeout}
	conn, err := dialer.DialContext(ctx, protocol, addr)
	if err != nil {
		return nil, err
	}
	client, err := blazerpc.NewClient(conn, p.opt)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return client, nil
}

// Put 将包装的 client 放回池中，若池满则关闭
func (p *Pool) Put(pc *pooledClient) {
	if pc == nil {
		return
	}
	if !pc.client.IsAvailable() {
		p.mu.Lock()
		p.numConn--
		p.mu.Unlock()
		_ = pc.client.Close()
		return
	}
	// 尝试放回空闲队列
	select {
	case p.clients <- pc:
		// 成功放回
	default:
		// 池满，关闭连接并减少计数
		p.mu.Lock()
		p.numConn--
		p.mu.Unlock()
		_ = pc.client.Close()
	}
}

// Close 关闭池中所有连接
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.clients)
	for pc := range p.clients {
		_ = pc.client.Close()
	}
	p.numConn = 0
}
