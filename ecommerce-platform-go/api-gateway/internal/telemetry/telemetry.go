package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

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

// Telemetry owns the Prometheus registry, HTTP request histogram, and OTel TracerProvider.
type Telemetry struct {
	Registry       *prometheus.Registry
	RequestLatency *prometheus.HistogramVec
	TracerProvider *sdktrace.TracerProvider
	Tracer         trace.Tracer
	serviceName    string
	logger         *slog.Logger
}

// New initializes Prometheus metrics and OpenTelemetry tracing with Zipkin v2 export.
// Startup never fails if Zipkin is offline (the batch exporter sends asynchronously).
func New(serviceName, zipkinEndpoint string, logger *slog.Logger) *Telemetry {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = "api-gateway"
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

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(serviceName),
	)

	var opts []sdktrace.TracerProviderOption
	opts = append(opts,
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(res),
	)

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

type routeLabelKey struct{}

type routeLabel struct {
	path string
}

// SetRouteLabel updates the bounded Prometheus/span path label for the current request.
func SetRouteLabel(r *http.Request, label string) {
	if rl, ok := r.Context().Value(routeLabelKey{}).(*routeLabel); ok && rl != nil && label != "" {
		rl.path = label
	}
}

// Middleware wraps an HTTP handler with W3C traceparent extraction, span creation,
// and Prometheus http_server_requests_seconds recording.
func (t *Telemetry) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		rl := &routeLabel{path: r.URL.Path}
		ctx = context.WithValue(ctx, routeLabelKey{}, rl)

		spanName := "http " + strings.ToLower(r.Method) + " " + strings.ToLower(r.URL.Path)
		ctx, span := t.Tracer.Start(ctx, spanName,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", r.Method),
				attribute.String("url.path", r.URL.Path),
			),
		)
		defer span.End()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))

		dur := time.Since(start).Seconds()
		span.SetAttributes(attribute.Int("http.response.status_code", rec.status))

		t.RequestLatency.WithLabelValues(
			t.serviceName,
			t.serviceName,
			r.Method,
			rl.path,
			strconv.Itoa(rec.status),
		).Observe(dur)
	})
}

// statusRecorder captures the HTTP status code while preserving http.Flusher
// (required for unbuffered SSE streaming via httputil.ReverseProxy).
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wroteHeader {
		s.status = code
		s.wroteHeader = true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(p []byte) (int, error) {
	if !s.wroteHeader {
		s.wroteHeader = true
	}
	return s.ResponseWriter.Write(p)
}

func (s *statusRecorder) Flush() {
	if fl, ok := s.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (s *statusRecorder) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}
