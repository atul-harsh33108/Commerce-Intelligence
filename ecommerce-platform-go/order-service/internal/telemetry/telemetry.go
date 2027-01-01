package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/zipkin"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

const ServiceName = "order-service"

var (
	// HTTP SLO buckets required by docs/go-port-contracts.md Section 1.4.
	httpBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5}
)

// Metrics owns all Prometheus metrics exported on /actuator/prometheus.
type Metrics struct {
	Registry     *prometheus.Registry
	HTTPDuration *prometheus.HistogramVec
	DBInUse      prometheus.Gauge
	OutboxPend   prometheus.Gauge
	CBState      *prometheus.GaugeVec
	KafkaLag     *prometheus.GaugeVec
}

func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_server_requests_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: httpBuckets,
		}, []string{"application", "service", "method", "uri", "status"}),
		DBInUse: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "db_pool_connections_in_use",
			Help:        "Number of database pool connections currently in use.",
			ConstLabels: prometheus.Labels{"application": ServiceName, "service": ServiceName},
		}),
		OutboxPend: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "outbox_pending",
			Help:        "Number of unpublished outbox events.",
			ConstLabels: prometheus.Labels{"application": ServiceName, "service": ServiceName},
		}),
		CBState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "resilience4j_circuitbreaker_state",
			Help: "Circuit breaker state (1 for current state, 0 for others).",
		}, []string{"application", "service", "name", "state"}),
		KafkaLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "kafka_consumer_fetch_manager_records_lag",
			Help: "Kafka consumer records lag per topic.",
		}, []string{"application", "service", "topic"}),
	}
	reg.MustRegister(
		m.HTTPDuration,
		m.DBInUse,
		m.OutboxPend,
		m.CBState,
		m.KafkaLag,
	)
	return m
}

// SetCircuitBreakerState sets 1 for the active state and 0 for the other two states.
func (m *Metrics) SetCircuitBreakerState(name string, active client.BreakerState) {
	if m == nil {
		return
	}
	states := []client.BreakerState{client.StateClosed, client.StateOpen, client.StateHalfOpen}
	for _, s := range states {
		val := 0.0
		if s == active {
			val = 1.0
		}
		m.CBState.WithLabelValues(ServiceName, ServiceName, name, string(s)).Set(val)
	}
}

func (m *Metrics) SetKafkaLag(topic string, lag int64) {
	if m == nil {
		return
	}
	m.KafkaLag.WithLabelValues(ServiceName, ServiceName, topic).Set(float64(lag))
}

// InitTracer configures an OpenTelemetry TracerProvider exporting to Zipkin v2.
func InitTracer(ctx context.Context, zipkinEndpoint string, logger *slog.Logger) (*sdktrace.TracerProvider, func(context.Context) error, error) {
	if logger == nil {
		logger = slog.Default()
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(ServiceName),
		),
	)
	if err != nil {
		return nil, nil, err
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	}

	if strings.TrimSpace(zipkinEndpoint) != "" {
		exp, err := zipkin.New(zipkinEndpoint)
		if err != nil {
			logger.Warn("failed to initialize zipkin exporter; continuing without exporter", "endpoint", zipkinEndpoint, "err", err)
		} else {
			opts = append(opts, sdktrace.WithBatcher(exp))
		}
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return tp, tp.Shutdown, nil
}

// HTTPMiddleware creates server spans named EXACTLY `strings.ToLower("http " + method + " " + routePath)`
// (e.g. POST /api/orders -> "http post /api/orders") and records Prometheus request durations.
func HTTPMiddleware(tracer trace.Tracer, m *Metrics) gin.HandlerFunc {
	if tracer == nil {
		tracer = otel.Tracer(ServiceName)
	}
	return func(c *gin.Context) {
		start := time.Now()
		routePath := c.FullPath()
		if routePath == "" {
			routePath = c.Request.URL.Path
		}
		// Extract incoming W3C traceparent.
		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		spanName := strings.ToLower("http " + c.Request.Method + " " + routePath)
		ctx, span := tracer.Start(ctx, spanName,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.method", c.Request.Method),
				attribute.String("http.route", routePath),
				attribute.String("url.path", c.Request.URL.Path),
			),
		)
		defer span.End()

		c.Request = c.Request.WithContext(ctx)
		c.Next()

		status := c.Writer.Status()
		span.SetAttributes(attribute.Int("http.response.status_code", status))

		if m != nil && !strings.HasPrefix(c.Request.URL.Path, "/actuator/prometheus") {
			dur := time.Since(start).Seconds()
			m.HTTPDuration.WithLabelValues(
				ServiceName,
				ServiceName,
				c.Request.Method,
				routePath,
				fmt.Sprintf("%d", status),
			).Observe(dur)
		}
	}
}
