package telemetry

import (
	"context"
	"database/sql"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/zipkin"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	"go.opentelemetry.io/otel/trace"
)

// SLOBuckets matches docs/go-port-contracts.md Section 1.4.
var SLOBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5}

// Telemetry owns the Prometheus registry, HTTP histogram, DB pool gauge, and OTel TracerProvider.
type Telemetry struct {
	Registry       *prometheus.Registry
	RequestLatency *prometheus.HistogramVec
	TracerProvider *sdktrace.TracerProvider
	Tracer         trace.Tracer
	serviceName    string
	logger         *slog.Logger
}

// New initializes Prometheus metrics and OpenTelemetry tracing with Zipkin v2 export.
// Non-fatal if Zipkin is offline.
func New(serviceName, zipkinEndpoint string, sqlDB *sql.DB, logger *slog.Logger) *Telemetry {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = "user-service"
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	hist := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_server_requests_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: SLOBuckets,
		},
		[]string{"application", "service", "method", "path", "status"},
	)
	reg.MustRegister(hist)

	if sqlDB != nil {
		reg.MustRegister(prometheus.NewGaugeFunc(
			prometheus.GaugeOpts{
				Name:        "db_pool_connections_in_use",
				Help:        "Number of database connections currently in use.",
				ConstLabels: prometheus.Labels{"application": serviceName, "service": serviceName},
			},
			func() float64 {
				return float64(sqlDB.Stats().InUse)
			},
		))
	}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(serviceName),
	)

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(res),
	}

	if strings.TrimSpace(zipkinEndpoint) != "" {
		exp, err := zipkin.New(zipkinEndpoint)
		if err != nil {
			logger.Warn("failed to initialize zipkin exporter; continuing without remote export",
				"endpoint", zipkinEndpoint, "err", err)
		} else {
			opts = append(opts, sdktrace.WithBatcher(exp))
		}
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)

	return &Telemetry{
		Registry:       reg,
		RequestLatency: hist,
		TracerProvider: tp,
		Tracer:         tp.Tracer(serviceName),
		serviceName:    serviceName,
		logger:         logger,
	}
}

// Shutdown flushes and stops the TracerProvider.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t.TracerProvider == nil {
		return nil
	}
	return t.TracerProvider.Shutdown(ctx)
}

// GinMiddleware extracts W3C traceparent, starts a server span, and records Prometheus latency.
func (t *Telemetry) GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()

		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		pathLabel := c.FullPath()
		if pathLabel == "" {
			pathLabel = c.Request.URL.Path
		}
		spanName := "http " + strings.ToLower(c.Request.Method) + " " + strings.ToLower(pathLabel)
		ctx, span := t.Tracer.Start(ctx, spanName,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", c.Request.Method),
				attribute.String("url.path", c.Request.URL.Path),
			),
		)
		defer span.End()

		c.Request = c.Request.WithContext(ctx)
		c.Next()

		status := c.Writer.Status()
		dur := time.Since(start).Seconds()
		span.SetAttributes(attribute.Int("http.response.status_code", status))

		metricPath := c.FullPath()
		if metricPath == "" {
			metricPath = "unmatched"
		}
		t.RequestLatency.WithLabelValues(
			t.serviceName,
			t.serviceName,
			c.Request.Method,
			metricPath,
			strconv.Itoa(status),
		).Observe(dur)
	}
}
