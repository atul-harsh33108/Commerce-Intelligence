package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/discovery"
	"github.com/ecommerce/api-gateway/internal/ratelimit"
)

type spyLimiter struct {
	calls atomic.Int32
}

func (s *spyLimiter) Allow(_ context.Context, _ string) (ratelimit.Result, error) {
	s.calls.Add(1)
	return ratelimit.Result{
		Allowed:         true,
		Remaining:       9,
		ReplenishRate:   5,
		BurstCapacity:   10,
		RequestedTokens: 1,
	}, nil
}

func TestRouter_AnalyticsRewriteAndSSEStreaming(t *testing.T) {
	releaseSecondChunk := make(chan struct{})
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/query":
			w.Header().Set("Content-Type", "text/event-stream")
			// Intentionally set Content-Length so we verify the gateway strips it.
			w.Header().Set("Content-Length", "999")
			fl, ok := w.(http.Flusher)
			if !ok {
				http.Error(w, "no flusher", http.StatusInternalServerError)
				return
			}
			_, _ = fmt.Fprint(w, "data: chunk-1\n\n")
			fl.Flush()
			<-releaseSecondChunk
			_, _ = fmt.Fprint(w, "data: chunk-2\n\n")
			fl.Flush()
		default:
			http.NotFound(w, r)
		}
	}))
	defer agent.Close()

	cfg := config.DefaultConfig()
	cfg.JWT.Secret = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	cfg.AgentURL = agent.URL
	cfg.Routes = config.DefaultRoutes(agent.URL)

	router, err := NewRouter(cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	gwSrv := httptest.NewServer(router)
	defer gwSrv.Close()

	// 1. /api/analytics/health -> /health
	resp, err := http.Get(gwSrv.URL + "/api/analytics/health")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"status":"ok"}` {
		t.Fatalf("health rewrite failed: status=%d body=%q", resp.StatusCode, body)
	}

	// 2. /api/analytics/query -> /api/query with unbuffered SSE & Content-Length stripped
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, gwSrv.URL+"/api/analytics/query", nil)
	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	if sseResp.Header.Get("Content-Length") != "" {
		t.Fatalf("expected Content-Length removed, got %q", sseResp.Header.Get("Content-Length"))
	}

	reader := bufio.NewReader(sseResp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("failed reading first SSE chunk BEFORE second chunk released: %v", err)
	}
	if !strings.Contains(line1, "chunk-1") {
		t.Fatalf("expected chunk-1 immediately, got %q", line1)
	}
	close(releaseSecondChunk)

	rest, _ := io.ReadAll(reader)
	if !strings.Contains(string(rest), "chunk-2") {
		t.Fatalf("expected chunk-2 after release, got %q", string(rest))
	}
}

func TestRouter_RoundRobinAndRateLimiterScope(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})

	var hits1, hits2 atomic.Int32
	var gotTrace atomic.Value
	makeBackend := func(counter *atomic.Int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			counter.Add(1)
			if tp := r.Header.Get("traceparent"); tp != "" {
				gotTrace.Store(tp)
			}
			w.WriteHeader(http.StatusOK)
		}))
	}
	b1 := makeBackend(&hits1)
	defer b1.Close()
	b2 := makeBackend(&hits2)
	defer b2.Close()

	u1, _ := url.Parse(b1.URL)
	u2, _ := url.Parse(b2.URL)
	p1, _ := strconv.Atoi(u1.Port())
	p2, _ := strconv.Atoi(u2.Port())

	disc := discovery.NewClient(discovery.Options{EurekaURL: "http://127.0.0.1:1/eureka"})
	disc.SetInstances("catalog-service", []discovery.Instance{
		{App: "CATALOG-SERVICE", InstanceID: "c1", IPAddr: u1.Hostname(), Port: p1, Status: "UP"},
		{App: "CATALOG-SERVICE", InstanceID: "c2", IPAddr: u2.Hostname(), Port: p2, Status: "UP"},
	})
	disc.SetInstances("user-service", []discovery.Instance{
		{App: "USER-SERVICE", InstanceID: "u1", IPAddr: u1.Hostname(), Port: p1, Status: "UP"},
	})

	limiter := &spyLimiter{}
	cfg := config.DefaultConfig()
	cfg.JWT.Secret = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	router, err := NewRouter(cfg, disc, limiter, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 4 calls to catalog-service should split 2/2 and NOT trigger rate limiter.
	for i := 0; i < 4; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/products", nil)
		req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("catalog req %d: got %d", i, rec.Code)
		}
	}
	if hits1.Load() != 2 || hits2.Load() != 2 {
		t.Fatalf("expected 2/2 round-robin split, got %d/%d", hits1.Load(), hits2.Load())
	}
	if limiter.calls.Load() != 0 {
		t.Fatalf("rate limiter must NOT run on catalog-service, got %d calls", limiter.calls.Load())
	}
	if gotTrace.Load() == nil {
		t.Fatal("expected traceparent propagated upstream")
	}

	// Call to user-service SHOULD trigger rate limiter.
	req := httptest.NewRequest(http.MethodPost, "/api/auth/login", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("user req: got %d", rec.Code)
	}
	if limiter.calls.Load() != 1 {
		t.Fatalf("expected 1 rate limiter call for user-service, got %d", limiter.calls.Load())
	}

	// Service with no instances -> 503.
	req503 := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
	rec503 := httptest.NewRecorder()
	router.ServeHTTP(rec503, req503)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for empty discovery, got %d", rec503.Code)
	}

	// Unmatched path -> 404.
	req404 := httptest.NewRequest(http.MethodGet, "/unknown/path", nil)
	rec404 := httptest.NewRecorder()
	router.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unmatched route, got %d", rec404.Code)
	}
}
