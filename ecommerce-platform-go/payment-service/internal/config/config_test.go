package config

import (
	"strings"
	"testing"
	"time"
)

const testJWTSecret = "test-only-signing-key-not-used-anywhere-else-0123456789"

func TestDBConfigDSNStripsJDBCAndInjectsDefaults(t *testing.T) {
	cfg := DBConfig{
		RawURL:            "jdbc:postgresql://localhost:5437/paymentdb",
		Username:          "paymentdb",
		Password:          "paymentdb",
		ConnectionTimeout: 3 * time.Second,
	}
	dsn, err := cfg.DSN()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.HasPrefix(dsn, "jdbc:") {
		t.Fatalf("expected jdbc: prefix stripped, got %q", dsn)
	}
	if !strings.Contains(dsn, "paymentdb:paymentdb@localhost:5437/paymentdb") {
		t.Fatalf("expected credentials injected, got %q", dsn)
	}
	if !strings.Contains(dsn, "connect_timeout=3") {
		t.Fatalf("expected connect_timeout=3, got %q", dsn)
	}
	if !strings.Contains(dsn, "sslmode=disable") {
		t.Fatalf("expected sslmode=disable, got %q", dsn)
	}
}

func TestPaymentFailureRateValidation(t *testing.T) {
	for _, valid := range []float64{0.0, 0.25, 0.5, 1.0} {
		cfg := DefaultConfig()
		cfg.JWT.Secret = testJWTSecret
		cfg.Payment.FailureRate = valid
		if err := cfg.Validate(); err != nil {
			t.Errorf("expected failure rate %v to be valid, got %v", valid, err)
		}
	}
	for _, invalid := range []float64{-0.01, -1.0, 1.01, 2.0} {
		cfg := DefaultConfig()
		cfg.JWT.Secret = testJWTSecret
		cfg.Payment.FailureRate = invalid
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected failure rate %v to fail validation", invalid)
		}
	}
}

func TestParseConfigServerPayloadAndEnvOverrides(t *testing.T) {
	body := []byte(`{
		"name": "payment-service",
		"profiles": ["dev"],
		"merged": {
			"server": {"port": 8085},
			"app": {
				"jwt": {"secret": "` + testJWTSecret + `", "issuer": "ecommerce"},
				"payment": {"failure-rate": "${PAYMENT_FAILURE_RATE:0.0}", "latency": "PT0.05S"},
				"outbox": {"batch-size": 100, "poll-interval-ms": 500}
			}
		}
	}`)
	lookup := func(k string) (string, bool) {
		switch k {
		case "PAYMENT_FAILURE_RATE":
			return "0.75", true
		case "OUTBOX_ENABLED":
			return "false", true
		case "DB_URL":
			return "jdbc:postgresql://db:5432/pay", true
		default:
			return "", false
		}
	}
	cfg, err := ParseConfigServerPayload(body, "http://cfg:8888", "dev", lookup)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Payment.FailureRate != 0.75 {
		t.Fatalf("expected failureRate=0.75, got %v", cfg.Payment.FailureRate)
	}
	if cfg.Payment.Latency != 50*time.Millisecond {
		t.Fatalf("expected latency=50ms, got %s", cfg.Payment.Latency)
	}
	if cfg.Outbox.Enabled {
		t.Fatalf("expected outbox disabled by env override")
	}
	if cfg.DB.RawURL != "jdbc:postgresql://db:5432/pay" {
		t.Fatalf("unexpected DB.RawURL: %q", cfg.DB.RawURL)
	}

	// Non-numeric PAYMENT_FAILURE_RATE returns error.
	badLookup := func(k string) (string, bool) {
		if k == "PAYMENT_FAILURE_RATE" {
			return "nope", true
		}
		return "", false
	}
	if _, err := ParseConfigServerPayload(body, "http://cfg:8888", "dev", badLookup); err == nil {
		t.Fatalf("expected error for non-numeric PAYMENT_FAILURE_RATE")
	}
}

func TestSafeEnvRedactsSecrets(t *testing.T) {
	cfg := DefaultConfig()
	cfg.JWT.Secret = testJWTSecret
	cfg.DB.Password = "super-secret"
	env := cfg.SafeEnv()
	if env["jwtSecret"] != "[REDACTED]" {
		t.Fatalf("expected jwtSecret redacted, got %v", env["jwtSecret"])
	}
	if env["dbPassword"] != "[REDACTED]" {
		t.Fatalf("expected dbPassword redacted, got %v", env["dbPassword"])
	}
}
