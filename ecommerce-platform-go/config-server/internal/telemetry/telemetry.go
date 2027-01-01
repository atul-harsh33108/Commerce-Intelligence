package telemetry

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/zipkin"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
)

const (
	// ServiceName identifies config-server in traces and metrics.
	ServiceName = "config-server"
	// DefaultZipkinEndpoint is the local Zipkin v2 span ingestion URL.
	DefaultZipkinEndpoint = "http://localhost:9411/api/v2/spans"
)

// InitTracer configures the global OpenTelemetry TracerProvider with W3C TraceContext
// propagation and a Zipkin v2 exporter. It never fails startup if Zipkin is unreachable.
func InitTracer(ctx context.Context, logger *slog.Logger) func(context.Context) error {
	if logger == nil {
		logger = slog.Default()
	}

	endpoint := strings.TrimSpace(os.Getenv("ZIPKIN_ENDPOINT"))
	if endpoint == "" {
		endpoint = DefaultZipkinEndpoint
	}

	// Always configure W3C TraceContext propagation even if exporter creation fails.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	exporter, err := zipkin.New(endpoint)
	if err != nil {
		logger.Warn("failed to initialize zipkin exporter; continuing without remote export",
			"endpoint", endpoint, "error", err)
		return func(context.Context) error { return nil }
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(ServiceName)),
	)
	if err != nil {
		logger.Warn("failed to build otel resource; continuing with default resource", "error", err)
		res = resource.Default()
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)

	logger.Info("tracing initialized", "service", ServiceName, "zipkinEndpoint", endpoint)
	return tp.Shutdown
}
