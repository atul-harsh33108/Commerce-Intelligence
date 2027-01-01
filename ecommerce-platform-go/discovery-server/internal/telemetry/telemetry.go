package telemetry

import (
	"context"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/zipkin"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// InitTracer configures global OpenTelemetry tracing with a Zipkin v2 exporter
// and W3C TraceContext propagation. It never fails startup if Zipkin is offline.
func InitTracer(ctx context.Context, serviceName, zipkinEndpoint string, logger *slog.Logger) func(context.Context) error {
	if logger == nil {
		logger = slog.Default()
	}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceNameKey.String(serviceName)),
	)
	if err != nil {
		logger.Warn("failed to construct otel resource; using default", "error", err)
		res = resource.Default()
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	}

	endpoint := strings.TrimSpace(zipkinEndpoint)
	if endpoint != "" {
		exp, expErr := zipkin.New(endpoint)
		if expErr != nil {
			logger.Warn("failed to initialize zipkin exporter; continuing without trace export",
				"endpoint", endpoint,
				"error", expErr,
			)
		} else {
			opts = append(opts, sdktrace.WithBatcher(exp))
			logger.Info("zipkin tracer initialized", "endpoint", endpoint)
		}
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)

	return func(shutdownCtx context.Context) error {
		return tp.Shutdown(shutdownCtx)
	}
}
