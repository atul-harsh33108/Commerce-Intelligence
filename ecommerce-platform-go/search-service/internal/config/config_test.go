package config

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseConfigServerPayloadAndEnvOverrides(t *testing.T) {
	payload := map[string]any{
		"name":     "search-service",
		"profiles": []string{"dev"},
		"merged": map[string]any{
			"server": map[string]any{"port": 8086},
			"spring": map[string]any{
				"elasticsearch": map[string]any{
					"uris":               "${ELASTICSEARCH_URIS:http://localhost:9200}",
					"connection-timeout": "2s",
					"socket-timeout":     "5s",
				},
				"kafka": map[string]any{
					"bootstrap-servers": "${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}",
				},
			},
			"eureka": map[string]any{
				"client": map[string]any{
					"service-url": map[string]any{
						"defaultZone": "${EUREKA_URL:http://localhost:8761/eureka/}",
					},
				},
			},
			"management": map[string]any{
				"zipkin": map[string]any{
					"tracing": map[string]any{
						"endpoint": "${ZIPKIN_ENDPOINT:http://localhost:9411/api/v2/spans}",
					},
				},
			},
			"app": map[string]any{
				"jwt": map[string]any{
					"secret":             "dev-only-signing-key-not-used-anywhere-else-0123456789",
					"issuer":             "ecommerce",
					"expiration-minutes": 60,
				},
				"search": map[string]any{
					"facet-size":              25,
					"recreate-index-on-start": false,
				},
				"kafka": map[string]any{
					"topics": map[string]any{
						"product-updated": "ecommerce.product.updated",
					},
					"groups": map[string]any{
						"search": "search-service",
					},
				},
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}

	// Defaults when env empty.
	cfg, err := ParseConfigServerPayload(body, "http://localhost:8888", "dev", func(string) (string, bool) {
		return "", false
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ServerPort != 8086 {
		t.Errorf("expected port 8086, got %d", cfg.ServerPort)
	}
	if len(cfg.Elasticsearch.URIs) != 1 || cfg.Elasticsearch.URIs[0] != "http://localhost:9200" {
		t.Errorf("unexpected ES URIs: %v", cfg.Elasticsearch.URIs)
	}
	if cfg.Elasticsearch.ConnTimeout != 2*time.Second || cfg.Elasticsearch.SocketTimeout != 5*time.Second {
		t.Errorf("unexpected ES timeouts: %v / %v", cfg.Elasticsearch.ConnTimeout, cfg.Elasticsearch.SocketTimeout)
	}
	if cfg.Search.FacetSize != 25 || cfg.Search.RecreateIndexOnStart {
		t.Errorf("unexpected search settings: %+v", cfg.Search)
	}
	if cfg.Kafka.DLTTopic() != "ecommerce.product.updated.search-service.DLT" {
		t.Errorf("unexpected DLT topic: %s", cfg.Kafka.DLTTopic())
	}

	// Env overrides win.
	env := map[string]string{
		"SERVER_PORT":             "18086",
		"ELASTICSEARCH_URIS":      "http://es1:9200,http://es2:9200",
		"KAFKA_BOOTSTRAP_SERVERS": "kafka1:9092,kafka2:9092",
		"EUREKA_URL":              "http://eureka:8761/eureka/",
		"ZIPKIN_ENDPOINT":         "http://zipkin:9411/api/v2/spans",
		"RECREATE_INDEX_ON_START": "true",
		"JWT_SECRET":              "override-signing-key-with-at-least-32-bytes-0123456789",
	}
	cfg2, err := ParseConfigServerPayload(body, "http://config:8888", "prod", func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg2.ServerPort != 18086 {
		t.Errorf("expected port 18086, got %d", cfg2.ServerPort)
	}
	if len(cfg2.Elasticsearch.URIs) != 2 || cfg2.Elasticsearch.URIs[1] != "http://es2:9200" {
		t.Errorf("unexpected ES URIs: %v", cfg2.Elasticsearch.URIs)
	}
	if len(cfg2.Kafka.BootstrapServers) != 2 || cfg2.Kafka.BootstrapServers[0] != "kafka1:9092" {
		t.Errorf("unexpected Kafka brokers: %v", cfg2.Kafka.BootstrapServers)
	}
	if !cfg2.Search.RecreateIndexOnStart {
		t.Errorf("expected RecreateIndexOnStart=true")
	}

	safe := cfg2.SafeEnv()
	if safe["jwtSecret"] != "[REDACTED]" {
		t.Errorf("expected redacted jwtSecret, got %v", safe["jwtSecret"])
	}
	if strings.Contains(safe["jwtSecret"].(string), "override") {
		t.Errorf("secret leaked in SafeEnv")
	}
}

func TestConfigServerLoaderRetryAndFailFast(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if r.URL.Path != "/search-service/dev" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"merged":{"app":{"jwt":{"secret":"dev-only-signing-key-not-used-anywhere-else-0123456789","issuer":"ecommerce"}}}}`))
	}))
	defer srv.Close()

	loader := &ConfigServerLoader{
		BaseURL:     srv.URL,
		Profile:     "dev",
		HTTPClient:  srv.Client(),
		MaxAttempts: 6,
		InitialWait: 5 * time.Millisecond,
		Multiplier:  1.5,
		MaxWait:     20 * time.Millisecond,
	}
	cfg, err := loader.Load(context.Background())
	if err != nil {
		t.Fatalf("expected success on retry, got: %v", err)
	}
	if attempts.Load() != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts.Load())
	}
	if cfg.ServerPort != 8086 {
		t.Errorf("expected default port 8086, got %d", cfg.ServerPort)
	}

	// Always failing -> fail fast after MaxAttempts.
	var failAttempts atomic.Int32
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failAttempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failSrv.Close()

	failLoader := &ConfigServerLoader{
		BaseURL:     failSrv.URL,
		Profile:     "dev",
		HTTPClient:  failSrv.Client(),
		MaxAttempts: 4,
		InitialWait: 2 * time.Millisecond,
		Multiplier:  1.5,
		MaxWait:     10 * time.Millisecond,
	}
	if _, err := failLoader.Load(context.Background()); err == nil {
		t.Fatal("expected error when config-server stays down")
	}
	if failAttempts.Load() != 4 {
		t.Errorf("expected 4 attempts, got %d", failAttempts.Load())
	}
}
