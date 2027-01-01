package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestCircuitBreakerOpensAndUpdatesPrometheusGauge(t *testing.T) {
	metrics := telemetry.NewMetrics()
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	fastRetry := client.RetryConfig{MaxAttempts: 2, BaseWait: time.Millisecond, Multiplier: 1}
	cat := client.NewCatalogClient(client.ClientOptions{
		BaseURL:       srv.URL,
		Retry:         &fastRetry,
		OnStateChange: metrics.SetCircuitBreakerState,
	})

	// MinimumNumberOfCalls=10, FailureRateThreshold=50%.
	// Because aspect order is CB(Retry(call)), each PriceLookup records ONE CB call (after retries).
	for i := 0; i < 10; i++ {
		_, err := cat.PriceLookup(context.Background(), []string{"p1"})
		var unavail *client.CatalogUnavailableError
		if !errors.As(err, &unavail) {
			t.Fatalf("call %d: expected CatalogUnavailableError, got %v", i, err)
		}
	}

	if cat.Breaker().State() != client.StateOpen {
		t.Fatalf("expected catalog CB open after 10 failures, got %s", cat.Breaker().State())
	}

	// Verify exact Prometheus gauge metric value.
	openVal := testutil.ToFloat64(metrics.CBState.WithLabelValues("order-service", "order-service", "catalog", "open"))
	closedVal := testutil.ToFloat64(metrics.CBState.WithLabelValues("order-service", "order-service", "catalog", "closed"))
	if openVal != 1.0 || closedVal != 0.0 {
		t.Fatalf("expected open=1 closed=0, got open=%v closed=%v", openVal, closedVal)
	}

	// Next call must short-circuit immediately without hitting HTTP server.
	callsBefore := calls.Load()
	_, _ = cat.PriceLookup(context.Background(), []string{"p1"})
	if calls.Load() != callsBefore {
		t.Fatalf("expected open CB to short-circuit; calls increased from %d to %d", callsBefore, calls.Load())
	}
	// Total HTTP calls should be 10 * 2 (2 retry attempts per CB call).
	if calls.Load() != 20 {
		t.Fatalf("expected 20 HTTP calls (10 CB calls x 2 retry attempts), got %d", calls.Load())
	}
}

func TestInventoryBreakerIgnoresOutOfStock409(t *testing.T) {
	metrics := telemetry.NewMetrics()
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  409,
			"message": "Insufficient stock for p1",
			"fieldErrors": map[string]string{
				"productKey": "p1",
				"requested":  "5",
				"available":  "1",
			},
		})
	}))
	defer srv.Close()

	fastRetry := client.RetryConfig{MaxAttempts: 3, BaseWait: time.Millisecond, Multiplier: 1}
	inv := client.NewInventoryClient(client.InventoryClientOptions{
		ClientOptions: client.ClientOptions{
			BaseURL:       srv.URL,
			Retry:         &fastRetry,
			OnStateChange: metrics.SetCircuitBreakerState,
		},
	})

	for i := 0; i < 15; i++ {
		_, err := inv.Reserve(context.Background(), "ord-"+string(rune('a'+i)), []client.ReserveLine{{ProductKey: "p1", Quantity: 5}})
		if !client.IsOutOfStock(err) {
			t.Fatalf("call %d: expected OutOfStockError, got %v", i, err)
		}
	}

	if inv.Breaker().State() != client.StateClosed {
		t.Fatalf("expected inventory CB to stay CLOSED on 409 OutOfStock, got %s", inv.Breaker().State())
	}
	// Retry must also ignore 409: exactly 15 HTTP calls (1 per Reserve).
	if calls.Load() != 15 {
		t.Fatalf("expected 15 HTTP calls (no retry on 409), got %d", calls.Load())
	}
}

func TestInventoryCompensationRetriesWithoutBreakerAndReturnsZeroOnExhaustion(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	compRetry := client.RetryConfig{MaxAttempts: 5, BaseWait: time.Millisecond, Multiplier: 1}
	inv := client.NewInventoryClient(client.InventoryClientOptions{
		ClientOptions:     client.ClientOptions{BaseURL: srv.URL},
		CompensationRetry: &compRetry,
	})

	got := inv.Release(context.Background(), "ord-comp-1")
	if got != 0 {
		t.Fatalf("expected 0 on exhausted compensation retry, got %d", got)
	}
	if calls.Load() != 5 {
		t.Fatalf("expected 5 compensation attempts, got %d", calls.Load())
	}
	if inv.Breaker().State() != client.StateClosed {
		t.Fatalf("compensation must not trip breaker; got %s", inv.Breaker().State())
	}
}

func TestClientForwardsAuthorizationAndTraceparent(t *testing.T) {
	var gotAuth, gotTP string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotTP = r.Header.Get("traceparent")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	tp := sdktrace.NewTracerProvider()
	defer tp.Shutdown(context.Background())
	otel.SetTracerProvider(tp)

	ctx, span := tp.Tracer("test").Start(context.Background(), "test-span")
	defer span.End()
	ctx = client.WithAuthorization(ctx, "Bearer my-jwt-token")

	cat := client.NewCatalogClient(client.ClientOptions{BaseURL: srv.URL})
	if _, err := cat.PriceLookup(ctx, []string{"p1"}); err != nil {
		t.Fatalf("PriceLookup: %v", err)
	}
	if gotAuth != "Bearer my-jwt-token" {
		t.Fatalf("expected Authorization header forwarded verbatim, got %q", gotAuth)
	}
	if len(gotTP) < 20 {
		t.Fatalf("expected W3C traceparent header injected, got %q", gotTP)
	}
}
