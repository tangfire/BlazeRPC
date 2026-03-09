package blazerpc

import (
	"context"
)

// Interceptor 服务端拦截器函数类型
type Interceptor func(ctx context.Context, req *Request, reply interface{}, next Handler) error

// Handler 是拦截器链中的下一个处理函数
type Handler func(ctx context.Context, req *Request, reply interface{}) error

// Request 封装了请求的完整信息，供拦截器使用
type Request struct {
	ServiceMethod string
	Seq           uint64
	Args          interface{}
}

// ClientInterceptor 客户端拦截器
type ClientInterceptor func(ctx context.Context, serviceMethod string, args, reply interface{}, next ClientHandler) error

// ClientHandler 客户端下一个调用
type ClientHandler func(ctx context.Context, serviceMethod string, args, reply interface{}) error
