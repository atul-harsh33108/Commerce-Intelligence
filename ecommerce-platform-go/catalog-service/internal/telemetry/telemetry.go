package telemetry

import (
	"context"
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

// Telemetry owns the Prometheus registry, HTTP histogram, cache counter, and OTel TracerProvider.
type Telemetry struct {
	Registry       *prometheus.Registry
	RequestLatency *prometheus.HistogramVec
	CacheGets      *prometheus.CounterVec
	TracerProvider *sdktrace.TracerProvider
	Tracer         trace.Tracer
	serviceName    string
	logger         *slog.Logger
}

func New(serviceName, zipkinEndpoint string, logger *slog.Logger) *Telemetry {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = "catalog-service"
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

	cacheGets := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cache_gets_total",
			Help: "Redis cache lookup results.",
		},
		[]string{"application", "cache", "result"},
	)
	reg.MustRegister(cacheGets)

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
		CacheGets:      cacheGets,
		TracerProvider: tp,
		Tracer:         tp.Tracer(serviceName),
		serviceName:    serviceName,
		logger:         logger,
	}
}

func (t *Telemetry) RecordCacheGet(cacheName, result string) {
	if t == nil || t.CacheGets == nil {
		return
	}
	t.CacheGets.WithLabelValues(t.serviceName, cacheName, result).Inc()
}

func (t *Telemetry) RegisterGaugeFunc(name, help string, fn func() float64) {
	if t == nil || t.Registry == nil {
		return
	}
	t.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        name,
		Help:        help,
		ConstLabels: prometheus.Labels{"application": t.serviceName},
	}, fn))
}

func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t == nil || t.TracerProvider == nil {
		return nil
	}
	return t.TracerProvider.Shutdown(ctx)
}

// GinMiddleware extracts W3C traceparent, opens a server span, and records http_server_requests_seconds.
func (t *Telemetry) GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))

		routePath := c.FullPath()
		if routePath == "" {
			routePath = c.Request.URL.Path
		}
		spanName := "http " + strings.ToLower(c.Request.Method) + " " + strings.ToLower(routePath)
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
		span.SetAttributes(attribute.Int("http.response.status_code", status))

		labelPath := c.FullPath()
		if labelPath == "" {
			labelPath = c.Request.URL.Path
		}
		t.RequestLatency.WithLabelValues(
			t.serviceName,
			t.serviceName,
			c.Request.Method,
			labelPath,
			strconv.Itoa(status),
		).Observe(time.Since(start).Seconds())
	}
}
