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

const devSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789" // 54 bytes

func TestNormalizeDSN(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		user    string
		pass    string
		timeout time.Duration
		wantSub []string
		wantNo  []string
		wantErr bool
	}{
		{
			name:    "jdbc prefix stripped with credentials and connect_timeout added",
			raw:     "jdbc:postgresql://localhost:5433/userdb",
			user:    "userdb",
			pass:    "userdb",
			timeout: 3 * time.Second,
			wantSub: []string{"postgresql://userdb:userdb@localhost:5433/userdb", "connect_timeout=3"},
			wantNo:  []string{"jdbc:"},
		},
		{
			name:    "preserves existing connect_timeout and sslmode",
			raw:     "jdbc:postgresql://db:5432/userdb?sslmode=require&connect_timeout=7",
			user:    "app",
			pass:    "p@ss",
			timeout: 3 * time.Second,
			wantSub: []string{"postgresql://app:p%40ss@db:5432/userdb", "sslmode=require", "connect_timeout=7"},
			wantNo:  []string{"connect_timeout=3"},
		},
		{
			name:    "plain postgresql url without overriding existing userinfo",
			raw:     "postgresql://orig:origpw@host:5432/userdb",
			user:    "",
			pass:    "",
			timeout: 3 * time.Second,
			wantSub: []string{"postgresql://orig:origpw@host:5432/userdb", "connect_timeout=3"},
		},
		{
			name:    "unsupported scheme fails",
			raw:     "jdbc:mysql://localhost:3306/dw",
			user:    "u",
			pass:    "p",
			timeout: 3 * time.Second,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeDSN(tc.raw, tc.user, tc.pass, tc.timeout)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			for _, sub := range tc.wantSub {
				if !strings.Contains(got, sub) {
					t.Errorf("got %q, expected substring %q", got, sub)
				}
			}
			for _, bad := range tc.wantNo {
				if strings.Contains(got, bad) {
					t.Errorf("got %q, did not expect substring %q", got, bad)
				}
			}
		})
	}
}

func TestParseConfigServerPayloadPrecedenceAndOverrides(t *testing.T) {
	body := []byte(`{
		"name": "user-service",
		"profiles": ["dev"],
		"propertySources": [
			{
				"name": "user-service-dev.yml",
				"source": {
					"spring.datasource.url": "${DB_URL:jdbc:postgresql://localhost:5433/userdb}",
					"spring.datasource.username": "userdb",
					"spring.datasource.password": "userdb",
					"spring.datasource.hikari.maximum-pool-size": 10,
					"spring.datasource.hikari.connection-timeout": 3000
				}
			},
			{
				"name": "application-dev.yml",
				"source": {
					"app.jwt.secret": "` + devSecret + `"
				}
			},
			{
				"name": "user-service.yml",
				"source": {
					"server.port": 8081
				}
			},
			{
				"name": "application.yml",
				"source": {
					"app.jwt.issuer": "ecommerce",
					"app.jwt.expiration-minutes": 60,
					"server.port": 9999,
					"eureka.client.service-url.defaultZone": "${EUREKA_URL:http://localhost:8761/eureka/}",
					"management.zipkin.tracing.endpoint": "${ZIPKIN_ENDPOINT:http://localhost:9411/api/v2/spans}"
				}
			}
		]
	}`)

	env := map[string]string{
		"DB_URL":                     "jdbc:postgresql://user-db:5432/userdb",
		"SPRING_DATASOURCE_USERNAME": "override_user",
		"SPRING_DATASOURCE_PASSWORD": "override_password",
		"SERVER_PORT":                "18081",
		"EUREKA_URL":                 "http://discovery:8761/eureka/",
		"ZIPKIN_ENDPOINT":            "http://zipkin:9411/api/v2/spans",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := ParseConfigServerPayload(body, "http://config:8888", "dev", lookup)
	if err != nil {
		t.Fatalf("ParseConfigServerPayload failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	if cfg.ServerPort != 18081 {
		t.Errorf("ServerPort = %d, want 18081", cfg.ServerPort)
	}
	if cfg.DB.URL != "jdbc:postgresql://user-db:5432/userdb" {
		t.Errorf("DB.URL = %q", cfg.DB.URL)
	}
	if cfg.DB.Username != "override_user" || cfg.DB.Password != "override_password" {
		t.Errorf("DB creds = %q/%q, want override_user/override_password", cfg.DB.Username, cfg.DB.Password)
	}
	if cfg.DB.MaxPoolSize != 10 {
		t.Errorf("DB.MaxPoolSize = %d, want 10", cfg.DB.MaxPoolSize)
	}
	if cfg.EurekaURL != "http://discovery:8761/eureka/" {
		t.Errorf("EurekaURL = %q", cfg.EurekaURL)
	}
	if cfg.ZipkinEndpoint != "http://zipkin:9411/api/v2/spans" {
		t.Errorf("ZipkinEndpoint = %q", cfg.ZipkinEndpoint)
	}
	if cfg.JWT.Secret != devSecret {
		t.Errorf("JWT.Secret mismatch")
	}

	// Ensure SafeEnv redacts secrets.
	safe := cfg.SafeEnv()
	if safe["jwtSecret"] != "[REDACTED]" {
		t.Errorf("jwtSecret not redacted: %v", safe["jwtSecret"])
	}
	if safe["dbPassword"] != "[REDACTED]" {
		t.Errorf("dbPassword not redacted: %v", safe["dbPassword"])
	}
}

func TestValidateRejectsShortOrEmptySecret(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty secret")
	}
	cfg.JWT.Secret = strings.Repeat("a", 31)
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for 31-byte secret")
	}
	cfg.JWT.Secret = "${JWT_SECRET}"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for unresolved placeholder secret")
	}
	cfg.JWT.Secret = devSecret
	if err := cfg.Validate(); err != nil {
		t.Fatalf("unexpected error for valid dev secret: %v", err)
	}
}

func TestManagerAtomicRefreshAndLoaderRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.URL.Path != "/user-service/dev" {
			http.NotFound(w, r)
			return
		}
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		exp := "60"
		if n >= 3 {
			exp = "120"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"merged":{"server":{"port":8081},"app":{"jwt":{"secret":"` + devSecret + `","issuer":"ecommerce","expiration-minutes":` + exp + `}}}}`))
	}))
	defer srv.Close()

	loader := &ConfigServerLoader{
		BaseURL:     srv.URL,
		Profile:     "dev",
		HTTPClient:  srv.Client(),
		MaxAttempts: 3,
		InitialWait: 5 * time.Millisecond,
		Multiplier:  1.5,
		MaxWait:     20 * time.Millisecond,
		LookupEnv:   func(string) (string, bool) { return "", false },
	}

	initial, err := loader.Load(context.Background())
	if err != nil {
		t.Fatalf("initial Load failed: %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("expected 2 attempts (1 transient failure + 1 success), got %d", calls.Load())
	}
	if initial.JWT.ExpirationMinutes != 60 {
		t.Errorf("ExpirationMinutes = %d, want 60", initial.JWT.ExpirationMinutes)
	}

	mgr, err := NewManager(initial, loader)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	refreshed, err := mgr.Refresh(context.Background())
	if err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if refreshed.JWT.ExpirationMinutes != 120 || mgr.Get().JWT.ExpirationMinutes != 120 {
		t.Errorf("expected refreshed ExpirationMinutes=120, got %d", mgr.Get().JWT.ExpirationMinutes)
	}
}
