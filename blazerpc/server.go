package blazerpc

import (
	"BlazeRPC/codec"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"
)

const MagicNumber = 0x3bef5c

const (
	connected        = "200 Connected to Gee RPC"
	defaultRPCPath   = "/_geerpc_"
	defaultDebugPath = "/debug/geerpc"
)

type Option struct {
	MagicNumber    int
	CodecType      codec.Type
	ConnectTimeout time.Duration
	HandleTimeout  time.Duration
}

var DefaultOption = &Option{
	MagicNumber:    MagicNumber,
	CodecType:      codec.GobType,
	ConnectTimeout: 10 * time.Second,
}

type Server struct {
	serviceMap   sync.Map
	limiter      *rate.Limiter
	interceptors []Interceptor // 拦截器链
	mu           sync.Mutex
	wg           sync.WaitGroup
	closeChan    chan struct{}
	closing      bool
}

func NewServer() *Server {
	return &Server{
		limiter:   rate.NewLimiter(rate.Limit(100), 200),
		closeChan: make(chan struct{}),
	}
}

// Use 注册全局拦截器
func (server *Server) Use(interceptors ...Interceptor) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.interceptors = append(server.interceptors, interceptors...)
}

// SetLimiter 设置限流器
func (server *Server) SetLimiter(r rate.Limit, b int) {
	server.limiter = rate.NewLimiter(r, b)
}

func (server *Server) Register(rcvr interface{}) error {
	s := newService(rcvr)
	if _, dup := server.serviceMap.LoadOrStore(s.name, s); dup {
		return errors.New("service already defined: " + s.name)
	}
	return nil
}

func (server *Server) RegisterToEtcd(etcdEndpoints []string, serviceAddr string, ttl int64) error {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   etcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	ctx := context.Background()
	resp, err := cli.Grant(ctx, ttl)
	if err != nil {
		return err
	}
	leaseID := resp.ID
	key := "/geerpc/" + serviceAddr
	_, err = cli.Put(ctx, key, serviceAddr, clientv3.WithLease(leaseID))
	if err != nil {
		return err
	}
	keepAliveCh, err := cli.KeepAlive(ctx, leaseID)
	if err != nil {
		return err
	}
	go func() {
		for range keepAliveCh {
		}
	}()
	log.Printf("rpc server registered to etcd: %s", serviceAddr)
	return nil
}

func (server *Server) findService(serviceMethod string) (svc *service, mtype *methodType, err error) {
	dot := strings.LastIndexByte(serviceMethod, '.')
	if dot < 0 {
		err = errors.New("rpc server:service/method request ill-formed: " + serviceMethod)
		return
	}
	serviceName, methodName := serviceMethod[:dot], serviceMethod[dot+1:]
	svci, ok := server.serviceMap.Load(serviceName)
	if !ok {
		err = errors.New("rpc server can't find service " + serviceName)
		return
	}
	svc = svci.(*service)
	mtype = svc.method[methodName]
	if mtype == nil {
		err = errors.New("rpc server can't find method " + methodName)
	}
	return
}

var DefaultServer = NewServer()

func Register(rcvr interface{}) error { return DefaultServer.Register(rcvr) }

// Accept 接受连接，支持优雅关闭
func (server *Server) Accept(lis net.Listener) {
	go func() {
		<-server.closeChan
		log.Println("server is shutting down, stop accepting new connections")
		_ = lis.Close()
	}()

	for {
		conn, err := lis.Accept()
		if err != nil {
			select {
			case <-server.closeChan:
				log.Println("listener closed, exiting accept loop")
				return
			default:
				log.Println("rpc server:accept error:", err)
				return
			}
		}
		server.wg.Add(1)
		go func() {
			defer server.wg.Done()
			server.ServeConn(conn)
		}()
	}
}

// Shutdown 优雅关闭服务
func (server *Server) Shutdown() {
	server.mu.Lock()
	if server.closing {
		server.mu.Unlock()
		return
	}
	server.closing = true
	close(server.closeChan)
	server.mu.Unlock()

	// 等待所有处理中的请求完成
	server.wg.Wait()
	log.Println("all requests finished, server shutdown complete")
}

func (server *Server) ServeConn(conn io.ReadWriteCloser) {
	defer func() {
		_ = conn.Close()
	}()
	var opt Option
	if err := json.NewDecoder(conn).Decode(&opt); err != nil {
		log.Println("rpc server:decode option error:", err)
		return
	}
	if opt.MagicNumber != MagicNumber {
		log.Println("rpc server:invalid magic number:", opt.MagicNumber)
		return
	}
	f := codec.NewCodecFuncMap[opt.CodecType]
	if f == nil {
		log.Println("rpc server:invalid codec type:", opt.CodecType)
		return
	}
	server.serveCodec(f(conn), &opt)
}

var invalidRequest = struct{}{}

func (server *Server) serveCodec(cc codec.Codec, opt *Option) {
	sending := new(sync.Mutex)
	wg := new(sync.WaitGroup)

	// 创建可取消的 context 以便限流器响应关闭信号
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-server.closeChan:
			cancel()
		}
	}()

	for {
		select {
		case <-server.closeChan:
			log.Println("server closing, stop reading new requests")
			wg.Wait()
			_ = cc.Close()
			return
		default:
		}

		if server.limiter != nil {
			if err := server.limiter.Wait(ctx); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				log.Println("rpc server: rate limiter wait error:", err)
				continue // 修正：继续下一次循环，而不是 break
			}
		}

		req, err := server.readRequest(cc)
		if err != nil {
			if req == nil {
				break
			}
			req.h.Error = err.Error()
			server.sendResponse(cc, req.h, invalidRequest, sending)
			continue
		}
		wg.Add(1)
		go server.handleRequest(cc, req, sending, wg, opt.HandleTimeout)
	}
	wg.Wait()
	_ = cc.Close()
}

type request struct {
	h            *codec.Header
	argv, replyv reflect.Value
	mtype        *methodType
	svc          *service
}

func (server *Server) readRequestHeader(cc codec.Codec) (*codec.Header, error) {
	var h codec.Header
	if err := cc.ReadHeader(&h); err != nil {
		if err != io.EOF && !errors.Is(err, io.ErrUnexpectedEOF) {
			log.Println("rpc server:read header error:", err)
		}
		return nil, err
	}
	return &h, nil
}

func (server *Server) readRequest(cc codec.Codec) (*request, error) {
	h, err := server.readRequestHeader(cc)
	if err != nil {
		return nil, err
	}
	req := &request{h: h}
	req.svc, req.mtype, err = server.findService(h.ServiceMethod)
	if err != nil {
		return req, err
	}
	req.argv = req.mtype.newArgv()
	req.replyv = req.mtype.newReplyv()

	argvi := req.argv.Interface()
	if req.argv.Type().Kind() != reflect.Ptr {
		argvi = req.argv.Addr().Interface()
	}
	if err := cc.ReadBody(argvi); err != nil {
		log.Println("rpc server:read argv error:", err)
		return req, err
	}
	return req, nil
}

func (server *Server) sendResponse(cc codec.Codec, h *codec.Header, body interface{}, sending *sync.Mutex) {
	sending.Lock()
	defer sending.Unlock()
	if err := cc.Write(h, body); err != nil {
		log.Println("rpc server:write response error:", err)
	}
}

func (server *Server) handleRequest(cc codec.Codec, req *request, sending *sync.Mutex, wg *sync.WaitGroup, timeout time.Duration) {
	defer wg.Done()

	var responded int32
	responseOnce := &sync.Once{}

	sendResponse := func(h *codec.Header, body interface{}) {
		responseOnce.Do(func() {
			server.sendResponse(cc, h, body, sending)
			atomic.StoreInt32(&responded, 1)
		})
	}

	done := make(chan struct{})

	go func() {
		defer close(done)
		// 构建拦截器链，修复闭包问题
		baseHandler := func(ctx context.Context, r *Request, reply interface{}) error {
			err := req.svc.call(req.mtype, req.argv, req.replyv)
			if err != nil {
				req.h.Error = err.Error()
				sendResponse(req.h, invalidRequest)
				return err
			}
			sendResponse(req.h, req.replyv.Interface())
			return nil
		}

		handler := baseHandler
		for i := len(server.interceptors) - 1; i >= 0; i-- {
			// 显式捕获 interceptor 变量
			interceptor := server.interceptors[i]
			next := handler
			handler = func(interceptor Interceptor, next Handler) Handler {
				return func(ctx context.Context, r *Request, reply interface{}) error {
					return interceptor(ctx, r, reply, next)
				}
			}(interceptor, next)
		}

		rpcReq := &Request{
			ServiceMethod: req.h.ServiceMethod,
			Seq:           req.h.Seq,
			Args:          req.argv.Interface(),
		}
		ctx := context.Background()
		if req.h.Metadata != nil {
			ctx = context.WithValue(ctx, "tracing_metadata", req.h.Metadata)
		}

		_ = handler(ctx, rpcReq, nil)
	}()

	if timeout == 0 {
		<-done
		return
	}

	select {
	case <-time.After(timeout):
		if atomic.LoadInt32(&responded) == 0 {
			req.h.Error = fmt.Sprintf("rpc server: request handle timeout: expect within %s", timeout)
			sendResponse(req.h, invalidRequest)
		}
	case <-done:
	}
}
