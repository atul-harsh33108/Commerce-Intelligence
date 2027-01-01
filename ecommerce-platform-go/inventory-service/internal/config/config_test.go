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

func TestDBConfigDSNStripsJDBCPrefix(t *testing.T) {
	db := DBConfig{
		RawURL:            "jdbc:postgresql://localhost:5435/inventorydb",
		Username:          "inventorydb",
		Password:          "secret",
		ConnectionTimeout: 3 * time.Second,
	}
	dsn, err := db.DSN()
	if err != nil {
		t.Fatalf("DSN error: %v", err)
	}
	if strings.HasPrefix(dsn, "jdbc:") {
		t.Fatalf("expected jdbc: prefix stripped, got %s", dsn)
	}
	if !strings.Contains(dsn, "inventorydb:secret@localhost:5435/inventorydb") {
		t.Fatalf("expected credentials injected, got %s", dsn)
	}
	if !strings.Contains(dsn, "connect_timeout=3") {
		t.Fatalf("expected connect_timeout=3, got %s", dsn)
	}
	if !strings.Contains(dsn, "sslmode=disable") {
		t.Fatalf("expected sslmode=disable, got %s", dsn)
	}
}

func TestResolvePlaceholders(t *testing.T) {
	t.Setenv("TEST_INV_VAR", "custom-val")
	got := ResolvePlaceholders("prefix-${TEST_INV_VAR:default}-${UNSET_INV_VAR:fallback}")
	if got != "prefix-custom-val-fallback" {
		t.Fatalf("unexpected placeholder result: %q", got)
	}
}

func TestConfigServerLoaderRetriesAndSucceeds(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/inventory-service/dev" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		if hits.Add(1) < 3 {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"name": "inventory-service",
			"profiles": ["dev"],
			"propertySources": [
				{"name": "inventory-service.yml", "source": {"server.port": 8083, "app.outbox.batch-size": 100}},
				{"name": "application-dev.yml", "source": {"app.jwt.secret": "dev-only-signing-key-not-used-anywhere-else-0123456789"}}
			]
		}`))
	}))
	defer srv.Close()

	loader := NewConfigServerLoaderWithOptions(srv.URL, "dev", srv.Client(), func(context.Context, time.Duration) error {
		return nil
	}, nil)
	cfg, err := loader.Load(context.Background())
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", hits.Load())
	}
	if cfg.ServerPort != 8083 {
		t.Fatalf("expected port 8083, got %d", cfg.ServerPort)
	}
	if cfg.DB.MaxOpenConns != 16 {
		t.Fatalf("expected max open conns 16, got %d", cfg.DB.MaxOpenConns)
	}
	if cfg.Outbox.BatchSize != 100 {
		t.Fatalf("expected outbox batch size 100, got %d", cfg.Outbox.BatchSize)
	}
}

type stubLoader struct {
	cfg *Config
}

func (s stubLoader) Load(context.Context) (*Config, error) { return s.cfg, nil }

func TestManagerAtomicRefresh(t *testing.T) {
	initial := &Config{AppName: AppName, Outbox: OutboxConfig{Enabled: true}}
	next := &Config{AppName: AppName, Outbox: OutboxConfig{Enabled: false}}
	mgr, err := NewManager(initial, stubLoader{cfg: next})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	if !mgr.Get().Outbox.Enabled {
		t.Fatalf("expected initial Outbox.Enabled=true")
	}
	if _, err := mgr.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if mgr.Get().Outbox.Enabled {
		t.Fatalf("expected refreshed Outbox.Enabled=false")
	}
}
