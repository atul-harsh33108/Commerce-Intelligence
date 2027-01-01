package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/telemetry"
)

type okRedis struct{}

func (okRedis) Ping(context.Context) error { return nil }

func TestDualPortIsolation_TrafficVsManagement(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.JWT.Secret = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	mgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	tel := telemetry.New(cfg.AppName, "", nil)
	defer tel.Shutdown(context.Background())

	gw, err := NewGateway(mgr, tel, nil, nil, okRedis{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Traffic server (:8080) MUST NOT serve /actuator/env — hits auth and returns 401.
	tReq := httptest.NewRequest(http.MethodGet, "/actuator/env", nil)
	tRec := httptest.NewRecorder()
	gw.TrafficHandler.ServeHTTP(tRec, tReq)
	if tRec.Code != http.StatusUnauthorized {
		t.Fatalf("traffic server /actuator/env: got %d, want 401", tRec.Code)
	}

	// 2. Management server (:9090) serves /actuator/gateway/routes with all 8 routes.
	rReq := httptest.NewRequest(http.MethodGet, "/actuator/gateway/routes", nil)
	rRec := httptest.NewRecorder()
	gw.ManagementHandler.ServeHTTP(rRec, rReq)
	if rRec.Code != http.StatusOK {
		t.Fatalf("management /actuator/gateway/routes: got %d, want 200", rRec.Code)
	}
	var routes []config.RouteConfig
	if err := json.Unmarshal(rRec.Body.Bytes(), &routes); err != nil {
		t.Fatalf("decode routes: %v", err)
	}
	if len(routes) != 8 {
		t.Fatalf("expected 8 routes, got %d", len(routes))
	}

	// 3. Management /actuator/env must redact JWT secret.
	eReq := httptest.NewRequest(http.MethodGet, "/actuator/env", nil)
	eRec := httptest.NewRecorder()
	gw.ManagementHandler.ServeHTTP(eRec, eReq)
	if eRec.Code != http.StatusOK {
		t.Fatalf("management /actuator/env: got %d, want 200", eRec.Code)
	}
	if strings.Contains(eRec.Body.String(), cfg.JWT.Secret) {
		t.Fatal("management /actuator/env leaked raw JWT secret!")
	}

	// 4. Management /actuator/health returns UP with Redis UP.
	hReq := httptest.NewRequest(http.MethodGet, "/actuator/health", nil)
	hRec := httptest.NewRecorder()
	gw.ManagementHandler.ServeHTTP(hRec, hReq)
	if hRec.Code != http.StatusOK || !strings.Contains(hRec.Body.String(), `"UP"`) {
		t.Fatalf("management /actuator/health: status=%d body=%s", hRec.Code, hRec.Body.String())
	}

	// 5. Management /actuator/prometheus exposes http_server_requests_seconds with SLO labels.
	pReq := httptest.NewRequest(http.MethodGet, "/actuator/prometheus", nil)
	pRec := httptest.NewRecorder()
	gw.ManagementHandler.ServeHTTP(pRec, pReq)
	if pRec.Code != http.StatusOK {
		t.Fatalf("management /actuator/prometheus: got %d, want 200", pRec.Code)
	}
	promBody := pRec.Body.String()
	for _, needle := range []string{
		"http_server_requests_seconds_bucket",
		`application="api-gateway"`,
		`service="api-gateway"`,
		`le="0.01"`,
		`le="5"`,
	} {
		if !strings.Contains(promBody, needle) {
			t.Errorf("prometheus output missing %q", needle)
		}
	}
}
