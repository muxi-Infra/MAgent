// Package telemetry 初始化 OpenTelemetry 分布式追踪（兼容 CozeLoop / 通用 OTLP HTTP 后端）。
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/agent"
)

const defaultCozeLoopOTLPEndpoint = "https://api.coze.cn/v1/loop/opentelemetry/v1/traces"

// Init 根据配置初始化全局 OTel TracerProvider 与 W3C TraceContext 传播器。
// 当 telemetry.enabled=false（且未配置有效 endpoint）时返回空操作 shutdown，零额外开销。
func Init(ctx context.Context, cfg config.TelemetryConfig, logger *slog.Logger) (func(context.Context) error, error) {
	noop := func(context.Context) error { return nil }
	if logger == nil {
		logger = slog.Default()
	}

	// 始终注册 W3C TraceContext 传播器，便于测试与未开启导出时的上下文透传。
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	agent.SetTraceConfig(agent.TraceConfig{
		ContentCapture:    cfg.EffectiveContentCapture(),
		MaxAttributeBytes: cfg.EffectiveMaxAttributeBytes(),
	})

	if !cfg.Enabled {
		return noop, nil
	}

	endpoint, headers := resolveEndpointAndHeaders(cfg)
	if endpoint == "" {
		return noop, fmt.Errorf("telemetry: enabled=true requires otlpTracesEndpoint or COZELOOP_WORKSPACE_ID+COZELOOP_API_TOKEN")
	}

	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpointURL(endpoint),
		otlptracehttp.WithCompression(otlptracehttp.GzipCompression),
		otlptracehttp.WithTimeout(cfg.EffectiveExportTimeout()),
	}
	if len(headers) > 0 {
		opts = append(opts, otlptracehttp.WithHeaders(headers))
	}

	exp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return noop, fmt.Errorf("telemetry: create otlp http exporter: %w", err)
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(cfg.EffectiveServiceName()),
		),
	)
	if err != nil {
		_ = exp.Shutdown(context.Background())
		return noop, fmt.Errorf("telemetry: build resource: %w", err)
	}

	sampler := sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.EffectiveSampleRatio()))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp,
			sdktrace.WithMaxQueueSize(cfg.EffectiveMaxQueueSize()),
			sdktrace.WithBatchTimeout(2*time.Second),
			sdktrace.WithExportTimeout(cfg.EffectiveExportTimeout()),
		),
		sdktrace.WithSampler(sampler),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Warn("opentelemetry error", "error", err)
	}))

	logger.Info("opentelemetry tracing initialized",
		"service", cfg.EffectiveServiceName(),
		"endpoint", endpoint,
		"sample_ratio", cfg.EffectiveSampleRatio(),
		"content_capture", cfg.EffectiveContentCapture(),
		"max_attribute_bytes", cfg.EffectiveMaxAttributeBytes(),
	)

	return func(shutdownCtx context.Context) error {
		if err := tp.Shutdown(shutdownCtx); err != nil {
			logger.Error("opentelemetry tracer shutdown failed", "error", err)
			return err
		}
		return nil
	}, nil
}

func resolveEndpointAndHeaders(cfg config.TelemetryConfig) (string, map[string]string) {
	endpoint := strings.TrimSpace(cfg.OTLPTracesEndpoint)
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
	}

	headers := maps.Clone(cfg.OTLPHeaders)
	if headers == nil {
		headers = make(map[string]string)
	}

	// 支持 CozeLoop 环境变量快捷注入（与配置显式 Header 共存，配置文件优先）。
	wsID := strings.TrimSpace(os.Getenv("COZELOOP_WORKSPACE_ID"))
	apiToken := strings.TrimSpace(os.Getenv("COZELOOP_API_TOKEN"))
	if wsID != "" && !hasHeaderCaseInsensitive(headers, "cozeloop-workspace-id") {
		headers["cozeloop-workspace-id"] = wsID
	}
	if apiToken != "" && !hasHeaderCaseInsensitive(headers, "Authorization") {
		headers["Authorization"] = "Bearer " + apiToken
	}
	if endpoint == "" && wsID != "" && apiToken != "" {
		endpoint = defaultCozeLoopOTLPEndpoint
	}
	return endpoint, headers
}

func hasHeaderCaseInsensitive(headers map[string]string, key string) bool {
	for k := range headers {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
}
