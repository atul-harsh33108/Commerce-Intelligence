package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ecommerce/order-service/internal/discovery"
	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel/trace"
)

const (
	DefaultConnectTimeout = 2000 * time.Millisecond
	DefaultReadTimeout    = 3000 * time.Millisecond
)

// ProductSnapshot is the catalog-service bulk lookup item used for order pricing.
type ProductSnapshot struct {
	ProductKey string           `json:"productKey"`
	Name       string           `json:"name"`
	Category   *string          `json:"category"`
	Price      *decimal.Decimal `json:"price"`
	Active     bool             `json:"active"`
}

// ReserveLine is a single line in POST /api/inventory/reserve.
type ReserveLine struct {
	ProductKey string `json:"productKey"`
	Quantity   int    `json:"quantity"`
}

// ReserveResponse is the response from inventory-service reserve/release/confirm endpoints.
type ReserveResponse struct {
	OrderKey      string `json:"orderKey"`
	LinesReserved int    `json:"linesReserved"`
}

// CatalogUnavailableError triggers HTTP 503 with Retry-After: 5.
type CatalogUnavailableError struct {
	Cause error
}

func (e *CatalogUnavailableError) Error() string {
	return "The product catalogue is temporarily unavailable. Please retry."
}
func (e *CatalogUnavailableError) Unwrap() error { return e.Cause }

// InventoryUnavailableError triggers HTTP 503 with Retry-After: 5.
type InventoryUnavailableError struct {
	Cause error
}

func (e *InventoryUnavailableError) Error() string {
	return "Stock could not be reserved right now. Please retry."
}
func (e *InventoryUnavailableError) Unwrap() error { return e.Cause }

// OutOfStockError represents HTTP 409 InsufficientStock from inventory-service.
// It is ignored by BOTH the inventory circuit breaker and inventory retry.
type OutOfStockError struct {
	ProductKey string
	Requested  string
	Available  string
	Message    string
}

func (e *OutOfStockError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("Insufficient stock for %s", e.ProductKey)
}

func IsOutOfStock(err error) bool {
	var target *OutOfStockError
	return errors.As(err, &target)
}

// CatalogGateway looks up authoritative prices from catalog-service.
type CatalogGateway interface {
	PriceLookup(ctx context.Context, productKeys []string) (map[string]ProductSnapshot, error)
}

// InventoryGateway coordinates stock reservation, release, and confirmation with inventory-service.
type InventoryGateway interface {
	Reserve(ctx context.Context, orderKey string, lines []ReserveLine) (int, error)
	Release(ctx context.Context, orderKey string) int
	Confirm(ctx context.Context, orderKey string) int
}

type authHeaderCtxKey struct{}

// WithAuthorization stores the raw inbound Authorization header on ctx for downstream forwarding.
func WithAuthorization(ctx context.Context, header string) context.Context {
	if strings.TrimSpace(header) == "" {
		return ctx
	}
	return context.WithValue(ctx, authHeaderCtxKey{}, header)
}

// AuthorizationFromContext retrieves the raw Authorization header stored on ctx.
func AuthorizationFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(authHeaderCtxKey{}).(string)
	return v
}

// NewHTTPClient creates an HTTP client with 2000ms connect timeout and 3000ms read timeout.
func NewHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: DefaultConnectTimeout}
	tr := &http.Transport{
		DialContext:         dialer.DialContext,
		MaxIdleConns:        50,
		MaxIdleConnsPerHost: 20,
		IdleConnTimeout:     30 * time.Second,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   DefaultReadTimeout,
	}
}

func injectTraceparent(ctx context.Context, req *http.Request) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags))
}

func forwardHeaders(ctx context.Context, req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if auth := AuthorizationFromContext(ctx); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	injectTraceparent(ctx, req)
}

// CatalogClient calls catalog-service POST /api/products/bulk with CB(Retry(call)).
type CatalogClient struct {
	resolver   discovery.Resolver
	baseURL    string // optional test override
	httpClient *http.Client
	breaker    *CircuitBreaker
	retry      RetryConfig
	logger     *slog.Logger
}

type ClientOptions struct {
	Resolver      discovery.Resolver
	BaseURL       string
	HTTPClient    *http.Client
	Breaker       *CircuitBreaker
	Retry         *RetryConfig
	OnStateChange func(name string, state BreakerState)
	Logger        *slog.Logger
}

func NewCatalogClient(opts ClientOptions) *CatalogClient {
	hc := opts.HTTPClient
	if hc == nil {
		hc = NewHTTPClient()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	cb := opts.Breaker
	if cb == nil {
		cb = NewCircuitBreaker(CircuitBreakerConfig{
			Name:                   "catalog",
			SlidingWindowSize:      20,
			MinimumNumberOfCalls:   10,
			FailureRateThreshold:   50,
			SlowCallDuration:       2 * time.Second,
			SlowCallRateThreshold:  60,
			WaitDurationInOpen:     10 * time.Second,
			PermittedHalfOpenCalls: 3,
			OnStateChange:          opts.OnStateChange,
		})
	}
	rcfg := RetryConfig{
		MaxAttempts: 3,
		BaseWait:    200 * time.Millisecond,
		Multiplier:  2.0,
		Jitter:      0.5,
	}
	if opts.Retry != nil {
		rcfg = *opts.Retry
	}
	return &CatalogClient{
		resolver:   opts.Resolver,
		baseURL:    strings.TrimRight(opts.BaseURL, "/"),
		httpClient: hc,
		breaker:    cb,
		retry:      rcfg,
		logger:     logger,
	}
}

func (c *CatalogClient) Breaker() *CircuitBreaker { return c.breaker }

func (c *CatalogClient) resolveBaseURL() (string, error) {
	if c.baseURL != "" {
		return c.baseURL, nil
	}
	if c.resolver != nil {
		if inst, ok := c.resolver.NextInstance("catalog-service"); ok {
			return inst.BaseURL(), nil
		}
	}
	return "", errors.New("no catalog-service instance available in discovery")
}

func (c *CatalogClient) PriceLookup(ctx context.Context, productKeys []string) (map[string]ProductSnapshot, error) {
	out := make(map[string]ProductSnapshot)
	if len(productKeys) == 0 {
		return out, nil
	}

	var snapshots []ProductSnapshot
	// Strict aspect order: CircuitBreaker(Retry(call))
	err := ExecuteWithBreakerAndRetry(ctx, c.breaker, c.retry, func() error {
		base, err := c.resolveBaseURL()
		if err != nil {
			return err
		}
		payload, err := json.Marshal(map[string][]string{"productKeys": productKeys})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/products/bulk", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		forwardHeaders(ctx, req)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("catalog bulk lookup HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		if err := json.Unmarshal(body, &snapshots); err != nil {
			return fmt.Errorf("decode catalog response: %w", err)
		}
		return nil
	})
	if err != nil {
		c.logger.Warn("catalog-service unavailable", "err", err)
		return nil, &CatalogUnavailableError{Cause: err}
	}

	for _, s := range snapshots {
		out[s.ProductKey] = s
	}
	return out, nil
}

// InventoryClient calls inventory-service with:
//   - Reserve: CB(Retry(call)), ignoring OutOfStockError (HTTP 409)
//   - Release / Confirm (inventoryCompensation): NO CB, Retry 5 attempts (500ms, x2); log ERROR & return 0 if exhausted
type InventoryClient struct {
	resolver   discovery.Resolver
	baseURL    string // optional test override
	httpClient *http.Client
	breaker    *CircuitBreaker
	retry      RetryConfig
	compRetry  RetryConfig
	logger     *slog.Logger
}

type InventoryClientOptions struct {
	ClientOptions
	CompensationRetry *RetryConfig
}

func NewInventoryClient(opts InventoryClientOptions) *InventoryClient {
	hc := opts.HTTPClient
	if hc == nil {
		hc = NewHTTPClient()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	cb := opts.Breaker
	if cb == nil {
		cb = NewCircuitBreaker(CircuitBreakerConfig{
			Name:                   "inventory",
			SlidingWindowSize:      20,
			MinimumNumberOfCalls:   10,
			FailureRateThreshold:   50,
			SlowCallDuration:       2 * time.Second,
			SlowCallRateThreshold:  60,
			WaitDurationInOpen:     10 * time.Second,
			PermittedHalfOpenCalls: 3,
			IgnoreError:            IsOutOfStock,
			OnStateChange:          opts.OnStateChange,
		})
	}
	rcfg := RetryConfig{
		MaxAttempts: 3,
		BaseWait:    200 * time.Millisecond,
		Multiplier:  2.0,
		Jitter:      0.5,
		IgnoreError: IsOutOfStock,
	}
	if opts.Retry != nil {
		rcfg = *opts.Retry
		if rcfg.IgnoreError == nil {
			rcfg.IgnoreError = IsOutOfStock
		}
	}
	compCfg := RetryConfig{
		MaxAttempts: 5,
		BaseWait:    500 * time.Millisecond,
		Multiplier:  2.0,
		Jitter:      0.0,
	}
	if opts.CompensationRetry != nil {
		compCfg = *opts.CompensationRetry
	}
	return &InventoryClient{
		resolver:   opts.Resolver,
		baseURL:    strings.TrimRight(opts.BaseURL, "/"),
		httpClient: hc,
		breaker:    cb,
		retry:      rcfg,
		compRetry:  compCfg,
		logger:     logger,
	}
}

func (c *InventoryClient) Breaker() *CircuitBreaker { return c.breaker }

func (c *InventoryClient) resolveBaseURL() (string, error) {
	if c.baseURL != "" {
		return c.baseURL, nil
	}
	if c.resolver != nil {
		if inst, ok := c.resolver.NextInstance("inventory-service"); ok {
			return inst.BaseURL(), nil
		}
	}
	return "", errors.New("no inventory-service instance available in discovery")
}

func (c *InventoryClient) Reserve(ctx context.Context, orderKey string, lines []ReserveLine) (int, error) {
	var reserved int
	// Strict aspect order: CircuitBreaker(Retry(call)), both ignoring OutOfStockError (409).
	err := ExecuteWithBreakerAndRetry(ctx, c.breaker, c.retry, func() error {
		base, err := c.resolveBaseURL()
		if err != nil {
			return err
		}
		payload, err := json.Marshal(map[string]any{
			"orderKey": orderKey,
			"lines":    lines,
		})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/inventory/reserve", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		forwardHeaders(ctx, req)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusConflict {
			return parseOutOfStock(body)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("inventory reserve HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var res ReserveResponse
		if err := json.Unmarshal(body, &res); err != nil {
			return fmt.Errorf("decode inventory reserve response: %w", err)
		}
		reserved = res.LinesReserved
		return nil
	})
	if err != nil {
		if IsOutOfStock(err) {
			return 0, err
		}
		c.logger.Warn("inventory-service unavailable on reserve", "orderKey", orderKey, "err", err)
		return 0, &InventoryUnavailableError{Cause: err}
	}
	return reserved, nil
}

// Release calls POST /api/inventory/release/{orderKey} with compensation retry (NO CB).
func (c *InventoryClient) Release(ctx context.Context, orderKey string) int {
	return c.compensate(ctx, "release", orderKey)
}

// Confirm calls POST /api/inventory/confirm/{orderKey} with compensation retry (NO CB).
func (c *InventoryClient) Confirm(ctx context.Context, orderKey string) int {
	return c.compensate(ctx, "confirm", orderKey)
}

func (c *InventoryClient) compensate(ctx context.Context, action, orderKey string) int {
	var count int
	err := Retry(ctx, c.compRetry, func() error {
		base, err := c.resolveBaseURL()
		if err != nil {
			return err
		}
		endpoint := fmt.Sprintf("%s/api/inventory/%s/%s", base, action, url.PathEscape(orderKey))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
		if err != nil {
			return err
		}
		forwardHeaders(ctx, req)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("inventory %s HTTP %d: %s", action, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var res ReserveResponse
		if len(bytes.TrimSpace(body)) > 0 {
			if err := json.Unmarshal(body, &res); err == nil {
				count = res.LinesReserved
			}
		}
		return nil
	})
	if err != nil {
		c.logger.Error("inventory compensation exhausted retries",
			"action", action,
			"orderKey", orderKey,
			"err", err,
		)
		return 0
	}
	return count
}

func parseOutOfStock(body []byte) error {
	var env struct {
		Message     string            `json:"message"`
		FieldErrors map[string]string `json:"fieldErrors"`
	}
	_ = json.Unmarshal(body, &env)
	return &OutOfStockError{
		ProductKey: env.FieldErrors["productKey"],
		Requested:  env.FieldErrors["requested"],
		Available:  env.FieldErrors["available"],
		Message:    env.Message,
	}
}
