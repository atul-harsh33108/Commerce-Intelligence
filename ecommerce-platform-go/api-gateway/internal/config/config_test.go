package config

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const devSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func TestParseConfigServerPayload_MergedAndPlaceholders(t *testing.T) {
	body := []byte(`{
		"name": "api-gateway",
		"profiles": ["dev"],
		"merged": {
			"server": {"port": 8080},
			"management": {
				"server": {"port": 9090},
				"zipkin": {"tracing": {"endpoint": "${ZIPKIN_ENDPOINT:http://localhost:9411/api/v2/spans}"}}
			},
			"app": {
				"jwt": {"secret": "` + devSecret + `", "issuer": "ecommerce", "expiration-minutes": 60},
				"services": {"agent": {"url": "${AGENT_URL:http://localhost:8000}"}}
			},
			"spring": {
				"data": {"redis": {"host": "${REDIS_HOST:localhost}", "port": "${REDIS_PORT:6379}", "timeout": "500ms"}},
				"cloud": {
					"gateway": {
						"server": {
							"webflux": {
								"routes": [
									{
										"id": "user-service",
										"uri": "lb://user-service",
										"predicates": ["Path=/api/auth/**,/api/users/**"],
										"filters": [{"name": "RequestRateLimiter", "args": {"redis-rate-limiter.replenishRate": "5", "redis-rate-limiter.burstCapacity": "10", "redis-rate-limiter.requestedTokens": "1"}}]
									},
									{
										"id": "analytics-agent-health",
										"uri": "${app.services.agent.url}",
										"predicates": ["Path=/api/analytics/health"],
										"filters": ["SetPath=/health"]
									},
									{
										"id": "analytics-agent",
										"uri": "${app.services.agent.url}",
										"predicates": ["Path=/api/analytics/**"],
										"filters": ["RewritePath=/api/analytics/(?<segment>.*), /api/$\\{segment}", "RemoveResponseHeader=Content-Length"],
										"metadata": {"response-timeout": "120000", "connect-timeout": "2000"}
									}
								]
							}
						}
					}
				}
			}
		}
	}`)

	env := map[string]string{
		"AGENT_URL":            "http://agent.internal:8000",
		"REDIS_HOST":           "redis.internal",
		"CORS_ALLOWED_ORIGINS": "http://example.com,http://other.com",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := ParseConfigServerPayload(body, "http://cfg:8888", "dev", lookup)
	if err != nil {
		t.Fatalf("ParseConfigServerPayload failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if cfg.AgentURL != "http://agent.internal:8000" {
		t.Fatalf("expected agent URL override, got %q", cfg.AgentURL)
	}
	if cfg.Redis.Host != "redis.internal" || cfg.Redis.Port != 6379 {
		t.Fatalf("unexpected redis config: %+v", cfg.Redis)
	}
	if len(cfg.CORS.AllowedOrigins) != 2 || cfg.CORS.AllowedOrigins[0] != "http://example.com" {
		t.Fatalf("unexpected CORS origins: %v", cfg.CORS.AllowedOrigins)
	}
	if len(cfg.Routes) != 3 {
		t.Fatalf("expected 3 routes, got %d", len(cfg.Routes))
	}
	if cfg.Routes[2].URI != "http://agent.internal:8000" {
		t.Fatalf("expected analytics URI resolved to env override, got %q", cfg.Routes[2].URI)
	}
	if got := cfg.Routes[2].Filters[0].Args["replacement"]; got != "/api/${segment}" {
		t.Fatalf("expected escaped replacement preserved as /api/${segment}, got %q", got)
	}

	safe := cfg.SafeEnv()
	if s, _ := safe["jwtSecret"].(string); s == devSecret || s == "" || !strings.Contains(s, "REDACTED") {
		t.Fatalf("SafeEnv leaked or omitted redacted jwtSecret: %v", safe["jwtSecret"])
	}
}

func TestConfigValidate_RejectsShortOrEmptySecret(t *testing.T) {
	cfg := DefaultConfig()
	cfg.JWT.Secret = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty JWT secret")
	}
	cfg.JWT.Secret = "too-short-secret"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for <32 byte JWT secret")
	}
	cfg.JWT.Secret = devSecret
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config with dev secret, got %v", err)
	}
}

func TestConfigServerLoader_RetryAndFailFast(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	loader := &ConfigServerLoader{
		BaseURL:     srv.URL,
		Profile:     "dev",
		HTTPClient:  srv.Client(),
		MaxAttempts: 3,
		InitialWait: 5 * time.Millisecond,
		Multiplier:  1.5,
		MaxWait:     15 * time.Millisecond,
	}
	_, err := loader.Load(context.Background())
	if err == nil {
		t.Fatal("expected fail-fast error")
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}
