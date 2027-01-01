package handler

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ecommerce/payment-service/internal/config"
	"github.com/ecommerce/payment-service/internal/security"
	"github.com/ecommerce/payment-service/internal/telemetry"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const testSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func makeJWT(t *testing.T, role string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "tester",
		"iss":  "ecommerce",
		"role": role,
		"uid":  int64(1),
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	s, err := tok.SignedString([]byte(testSecret))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return s
}

func TestRouterRBACAndValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.DefaultConfig()
	cfg.JWT.Secret = testSecret
	mgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	verifier, err := security.NewJWTVerifier(testSecret, "ecommerce")
	if err != nil {
		t.Fatalf("verifier: %v", err)
	}
	tel := telemetry.New("payment-service", "", nil)
	r := NewRouter(
		NewPaymentHandler(nil),
		NewActuatorHandler(mgr, nil, tel.Registry, nil),
		func() *security.JWTVerifier { return verifier },
		tel,
	)

	// Public liveness -> 200.
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/actuator/health/liveness", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on liveness, got %d", w.Code)
	}

	// ADMIN-only /actuator/env without token -> 401.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/actuator/env", nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /actuator/env, got %d", w.Code)
	}

	// ADMIN-only /actuator/env with ADMIN token -> 200 with redacted secrets.
	w = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/actuator/env", nil)
	req.Header.Set("Authorization", "Bearer "+makeJWT(t, "ADMIN"))
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on /actuator/env, got %d", w.Code)
	}
	var env map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode env: %v", err)
	}
	if env["jwtSecret"] != "[REDACTED]" || env["dbPassword"] != "[REDACTED]" {
		t.Fatalf("secrets not redacted: %+v", env)
	}

	// POST /api/payments unauthenticated -> 401.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/payments", bytes.NewBufferString(`{}`)))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on POST /api/payments, got %d", w.Code)
	}

	// POST /api/payments/order/x/refund as USER -> 403.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments/order/x/refund", nil)
	req.Header.Set("Authorization", "Bearer "+makeJWT(t, "USER"))
	r.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for USER on refund, got %d", w.Code)
	}

	// POST /api/payments invalid payload -> 400 with fieldErrors.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments", bytes.NewBufferString(`{"orderKey":"","sequential":0,"method":"INVALID","installments":0,"amount":-5}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeJWT(t, "USER"))
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid payment, got %d (%s)", w.Code, w.Body.String())
	}
	var errResp map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	fields, ok := errResp["fieldErrors"].(map[string]any)
	if !ok || len(fields) != 5 {
		t.Fatalf("expected 5 fieldErrors, got %+v", errResp["fieldErrors"])
	}
}
