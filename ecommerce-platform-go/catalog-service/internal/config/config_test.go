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

func TestParseDuration(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"PT10M", 10 * time.Minute},
		{"PT1H", time.Hour},
		{"PT30S", 30 * time.Second},
		{"PT0.05S", 50 * time.Millisecond},
		{"PT1H30M15S", time.Hour + 30*time.Minute + 15*time.Second},
		{"10m", 10 * time.Minute},
		{"500ms", 500 * time.Millisecond},
	}
	for _, tc := range cases {
		got, err := ParseDuration(tc.in)
		if err != nil {
			t.Fatalf("ParseDuration(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseDuration(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	if _, err := ParseDuration("invalid"); err == nil {
		t.Fatal("expected error for invalid duration")
	}
}

func TestDBConfigDSNStripsJDBC(t *testing.T) {
	d := DBConfig{
		RawURL:            "jdbc:postgresql://catalog-db:5432/catalogdb",
		Username:          "catalogdb",
		Password:          "secretpass",
		ConnectionTimeout: 3000 * time.Millisecond,
	}
	dsn, err := d.DSN()
	if err != nil {
		t.Fatalf("DSN() error: %v", err)
	}
	if strings.HasPrefix(dsn, "jdbc:") {
		t.Fatalf("expected jdbc: prefix stripped, got %s", dsn)
	}
	if !strings.Contains(dsn, "catalogdb:secretpass@catalog-db:5432/catalogdb") {
		t.Fatalf("expected credentials injected, got %s", dsn)
	}
	if !strings.Contains(dsn, "connect_timeout=3") {
		t.Fatalf("expected connect_timeout=3, got %s", dsn)
	}
}

func TestParseConfigServerPayloadAndOverrides(t *testing.T) {
	body := []byte(`{
		"name": "catalog-service",
		"profiles": ["dev"],
		"merged": {
			"server": {"port": 8082},
			"spring": {
				"datasource": {
					"url": "${DB_URL:jdbc:postgresql://localhost:5434/catalogdb}",
					"username": "catalogdb",
					"password": "catalogdb",
					"hikari": {"maximum-pool-size": 10, "connection-timeout": 3000}
				},
				"data": {"redis": {"host": "${REDIS_HOST:localhost}", "port": "${REDIS_PORT:6379}", "timeout": "500ms"}},
				"kafka": {"bootstrap-servers": "${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}"}
			},
			"app": {
				"jwt": {"secret": "dev-only-signing-key-not-used-anywhere-else-0123456789", "issuer": "ecommerce"},
				"outbox": {"batch-size": 500, "poll-interval-ms": 500},
				"catalog": {"cache-ttl": "PT10M"},
				"kafka": {"topics": {"product-updated": "ecommerce.product.updated"}}
			}
		}
	}`)
	env := map[string]string{
		"DB_URL":                  "jdbc:postgresql://pg:5432/cat",
		"REDIS_HOST":              "redis-host",
		"KAFKA_BOOTSTRAP_SERVERS": "k1:9092,k2:9092",
		"OUTBOX_ENABLED":          "false",
	}
	cfg, err := ParseConfigServerPayload(body, "http://cfg:8888", "dev", func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("parse error: %v", err)
	}
	if cfg.ServerPort != 8082 || cfg.Outbox.BatchSize != 500 || cfg.Catalog.CacheTTL != 10*time.Minute {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.Outbox.Enabled {
		t.Fatal("expected OUTBOX_ENABLED=false override")
	}
	if cfg.Redis.Host != "redis-host" || len(cfg.Kafka.BootstrapServers) != 2 {
		t.Fatalf("unexpected overrides: redis=%s kafka=%v", cfg.Redis.Host, cfg.Kafka.BootstrapServers)
	}
	safe := cfg.SafeEnv()
	if safe["jwtSecret"] != "[REDACTED]" || safe["dbPassword"] != "[REDACTED]" {
		t.Fatalf("secrets not redacted: %+v", safe)
	}
}

func TestConfigServerLoaderRetry(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"merged":{"app":{"jwt":{"secret":"test-only-signing-key-not-used-anywhere-else-0123456789","issuer":"ecommerce"}}}}`))
	}))
	defer srv.Close()

	loader := &ConfigServerLoader{
		BaseURL:     srv.URL,
		Profile:     "dev",
		MaxAttempts: 4,
		InitialWait: 10 * time.Millisecond,
		Multiplier:  1.5,
		MaxWait:     50 * time.Millisecond,
	}
	cfg, err := loader.Load(context.Background())
	if err != nil {
		t.Fatalf("expected eventual success, got: %v", err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", hits.Load())
	}
	if cfg.JWT.Issuer != "ecommerce" {
		t.Fatalf("unexpected issuer: %s", cfg.JWT.Issuer)
	}
}
