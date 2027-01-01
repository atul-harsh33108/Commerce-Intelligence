package handler

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ecommerce/catalog-service/internal/security"
)

func TestRouterNoRouteConflicts(t *testing.T) {
	v, _ := security.NewJWTVerifier("test-only-signing-key-not-used-anywhere-else-0123456789", "ecommerce")
	r := NewRouter(RouterOptions{
		ProductHandler:  NewProductHandler(nil, slog.Default()),
		ActuatorHandler: NewActuatorHandler(nil, nil, nil, nil, nil),
		VerifierFn:      func() *security.JWTVerifier { return v },
		Logger:          slog.Default(),
	})

	// Confirm /actuator/health/liveness works without auth.
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/actuator/health/liveness", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("liveness expected 200, got %d", rec.Code)
	}

	// Confirm /actuator/env requires ADMIN (401 without token).
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/actuator/env", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("/actuator/env expected 401, got %d", rec.Code)
	}

	// Confirm /error is permitted (returns 500, not 401).
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/error", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("/error expected 500, got %d", rec.Code)
	}
}
