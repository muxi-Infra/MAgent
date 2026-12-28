package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/config"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

func TestInitDisabledIsNoop(t *testing.T) {
	shutdown, err := Init(context.Background(), config.TelemetryConfig{Enabled: false}, nil)
	if err != nil {
		t.Fatalf("Init(disabled) failed: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}

func TestInitEnabledRegistersPropagatorAndShutsDown(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ratio := 1.0
	shutdown, err := Init(context.Background(), config.TelemetryConfig{
		Enabled:            true,
		ServiceName:        "magent-test",
		OTLPTracesEndpoint: srv.URL + "/v1/traces",
		SampleRatio:        &ratio,
	}, nil)
	if err != nil {
		t.Fatalf("Init(enabled) failed: %v", err)
	}

	ctx, span := otel.Tracer("test").Start(context.Background(), "root")
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	span.End()
	if carrier.Get("traceparent") == "" {
		t.Fatal("expected traceparent to be injected when telemetry is enabled")
	}

	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}

func TestResolveCozeLoopEnvFallback(t *testing.T) {
	t.Setenv("COZELOOP_WORKSPACE_ID", "1234567890")
	t.Setenv("COZELOOP_API_TOKEN", "sat_demo_token")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	ep, hdrs := resolveEndpointAndHeaders(config.TelemetryConfig{Enabled: true})
	if ep != defaultCozeLoopOTLPEndpoint {
		t.Fatalf("endpoint=%q, want %q", ep, defaultCozeLoopOTLPEndpoint)
	}
	if hdrs["cozeloop-workspace-id"] != "1234567890" {
		t.Fatalf("missing cozeloop-workspace-id header: %+v", hdrs)
	}
	if hdrs["Authorization"] != "Bearer sat_demo_token" {
		t.Fatalf("missing Authorization header: %+v", hdrs)
	}

	// 验证显式配置了空的 "Bearer " 占位符时仍能回退到环境变量。
	_, hdrsWithEmptyBearer := resolveEndpointAndHeaders(config.TelemetryConfig{
		Enabled: true,
		OTLPHeaders: map[string]string{
			"Authorization": "Bearer ",
		},
	})
	if hdrsWithEmptyBearer["Authorization"] != "Bearer sat_demo_token" {
		t.Fatalf("empty Bearer placeholder should fall back to env token, got %+v", hdrsWithEmptyBearer)
	}
}
