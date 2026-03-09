package tracing

import (
	"BlazeRPC/blazerpc"
	"context"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/ext"
	"github.com/uber/jaeger-client-go/config"
	"io"
	"log"
)

// InitJaeger 初始化Jaeger Tracer
func InitJaeger(serviceName string) (opentracing.Tracer, io.Closer, error) {
	cfg := &config.Configuration{
		ServiceName: serviceName,
		Sampler: &config.SamplerConfig{
			Type:  "const",
			Param: 1,
		},
		Reporter: &config.ReporterConfig{
			LogSpans:           true,
			LocalAgentHostPort: "127.0.0.1:6831",
		},
	}
	tracer, closer, err := cfg.NewTracer()
	if err != nil {
		return nil, nil, err
	}
	opentracing.SetGlobalTracer(tracer)
	return tracer, closer, nil
}

// ServerTracingInterceptor 服务端追踪拦截器（接收 tracer 参数）
func ServerTracingInterceptor(tracer opentracing.Tracer) blazerpc.Interceptor {
	return func(ctx context.Context, req *blazerpc.Request, reply interface{}, next blazerpc.Handler) error {
		// 从context中获取 metadata
		var parentSpan opentracing.SpanContext
		if md, ok := ctx.Value("tracing_metadata").(map[string]string); ok && len(md) > 0 {
			// 尝试从 metadata 中提取 span context
			if spanCtx, err := tracer.Extract(opentracing.TextMap, opentracing.TextMapCarrier(md)); err == nil {
				parentSpan = spanCtx
			}
		}
		// 创建 server span
		span := tracer.StartSpan(req.ServiceMethod, ext.RPCServerOption(parentSpan))
		defer span.Finish()
		ctx = opentracing.ContextWithSpan(ctx, span)
		return next(ctx, req, reply)
	}
}

// ClientTracingInterceptor 客户端追踪拦截器（使用全局 tracer）
func ClientTracingInterceptor() blazerpc.ClientInterceptor {
	return func(ctx context.Context, serviceMethod string, args, reply interface{}, next blazerpc.ClientHandler) error {
		span, ctx := opentracing.StartSpanFromContext(ctx, serviceMethod)
		defer span.Finish()

		// 将 span 注入到 metadata 中
		md := make(map[string]string)
		if err := span.Tracer().Inject(span.Context(), opentracing.TextMap, opentracing.TextMapCarrier(md)); err != nil {
			log.Printf("inject span error: %v", err)
		}
		ctx = context.WithValue(ctx, "tracing_metadata", md)
		return next(ctx, serviceMethod, args, reply)
	}
}
