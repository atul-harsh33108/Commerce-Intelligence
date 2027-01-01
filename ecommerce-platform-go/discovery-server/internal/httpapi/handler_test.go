package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/discovery-server/internal/actuator"
	"github.com/ecommerce/discovery-server/internal/config"
	"github.com/ecommerce/discovery-server/internal/registry"
	"github.com/gin-gonic/gin"
)

func newTestServer(t *testing.T) (*Server, *registry.Registry, http.Handler) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Config{
		ServerPort:           "8761",
		Hostname:             "localhost",
		EvictionInterval:     5 * time.Second,
		DefaultLeaseDuration: 30 * time.Second,
	}
	reg := registry.New(cfg.DefaultLeaseDuration, cfg.EvictionInterval, logger)
	metrics := actuator.NewMetrics(config.ServiceName, reg)
	srv := NewServer(cfg, reg, metrics)
	return srv, reg, srv.Router()
}

func doJSON(t *testing.T, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reqBody io.Reader
	if body != "" {
		reqBody = bytes.NewBufferString(body)
	}
	req := httptest.NewRequest(method, path, reqBody)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestRegisterWrappedAndFlatAndLookup(t *testing.T) {
	_, _, handler := newTestServer(t)

	// Empty registry returns empty slice [] (never null).
	rec := doJSON(t, handler, http.MethodGet, "/eureka/apps", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /eureka/apps status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"application":[]`) {
		t.Fatalf("expected empty application slice, got: %s", rec.Body.String())
	}

	// 1) Wrapped Eureka payload with Eureka port object.
	wrapped := `{
		"instance": {
			"instanceId": "catalog-1",
			"hostName": "catalog-host",
			"app": "catalog-service",
			"ipAddr": "10.0.1.10",
			"status": "UP",
			"port": {"$": 8082, "@enabled": "true"},
			"homePageUrl": "http://10.0.1.10:8082/",
			"healthCheckUrl": "http://10.0.1.10:8082/actuator/health"
		}
	}`
	rec = doJSON(t, handler, http.MethodPost, "/eureka/apps/catalog-service", wrapped)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("wrapped register status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
	}

	// 2) Flat JSON payload with bare integer port and omitted instanceId.
	flat := `{
		"hostName": "order-host",
		"ipAddr": "10.0.1.20",
		"port": 8084,
		"homePageUrl": "http://10.0.1.20:8084/",
		"healthCheckUrl": "http://10.0.1.20:8084/actuator/health"
	}`
	rec = doJSON(t, handler, http.MethodPost, "/eureka/apps/order-service", flat)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("flat register status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
	}

	// 3) Non-UP instance must be excluded from /eureka/apps and /eureka/apps/:app.
	down := `{
		"instanceId": "payment-down",
		"hostName": "pay-host",
		"ipAddr": "10.0.1.30",
		"status": "DOWN",
		"port": 8085
	}`
	rec = doJSON(t, handler, http.MethodPost, "/eureka/apps/payment-service", down)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("down register status = %d, want 204", rec.Code)
	}

	// GET /eureka/apps returns sorted UP apps only.
	rec = doJSON(t, handler, http.MethodGet, "/eureka/apps", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /eureka/apps status = %d, want 200", rec.Code)
	}
	var appsResp struct {
		Applications struct {
			VersionsDelta string `json:"versions__delta"`
			AppsHashcode  string `json:"apps__hashcode"`
			Application   []struct {
				Name     string `json:"name"`
				Instance []struct {
					InstanceID string `json:"instanceId"`
					Port       struct {
						Dollar  int    `json:"$"`
						Enabled string `json:"@enabled"`
					} `json:"port"`
				} `json:"instance"`
			} `json:"application"`
		} `json:"applications"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &appsResp); err != nil {
		t.Fatalf("decode /eureka/apps error: %v", err)
	}
	if appsResp.Applications.VersionsDelta != "1" {
		t.Fatalf("versions__delta = %q, want 1", appsResp.Applications.VersionsDelta)
	}
	if len(appsResp.Applications.Application) != 2 {
		t.Fatalf("got %d apps, want 2 (DOWN excluded): %s", len(appsResp.Applications.Application), rec.Body.String())
	}
	if appsResp.Applications.Application[0].Name != "CATALOG-SERVICE" || appsResp.Applications.Application[1].Name != "ORDER-SERVICE" {
		t.Fatalf("apps not sorted uppercase: %+v", appsResp.Applications.Application)
	}
	if appsResp.Applications.Application[1].Instance[0].InstanceID != "10.0.1.20:ORDER-SERVICE:8084" {
		t.Fatalf("unexpected generated instanceId: %+v", appsResp.Applications.Application[1].Instance[0])
	}
	if appsResp.Applications.Application[1].Instance[0].Port.Dollar != 8084 ||
		appsResp.Applications.Application[1].Instance[0].Port.Enabled != "true" {
		t.Fatalf("expected Eureka port object on encode, got: %+v", appsResp.Applications.Application[1].Instance[0].Port)
	}

	// GET /eureka/apps/:app
	rec = doJSON(t, handler, http.MethodGet, "/eureka/apps/catalog-service", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /eureka/apps/catalog-service status = %d, want 200", rec.Code)
	}
	// Unknown app -> 404
	rec = doJSON(t, handler, http.MethodGet, "/eureka/apps/missing-service", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /eureka/apps/missing-service status = %d, want 404", rec.Code)
	}
	// Only-DOWN app -> 404
	rec = doJSON(t, handler, http.MethodGet, "/eureka/apps/payment-service", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /eureka/apps/payment-service (DOWN only) status = %d, want 404", rec.Code)
	}
}

func TestRenewAndDeregister(t *testing.T) {
	_, _, handler := newTestServer(t)

	rec := doJSON(t, handler, http.MethodPost, "/eureka/apps/user-service", `{
		"instanceId": "user-1",
		"hostName": "user-host",
		"ipAddr": "10.0.2.1",
		"port": 8081
	}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("register status = %d, want 204", rec.Code)
	}

	// Renew known -> 200
	rec = doJSON(t, handler, http.MethodPut, "/eureka/apps/user-service/user-1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("renew known status = %d, want 200", rec.Code)
	}
	// Renew unknown -> 404
	rec = doJSON(t, handler, http.MethodPut, "/eureka/apps/user-service/unknown", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("renew unknown status = %d, want 404", rec.Code)
	}

	// Deregister known -> 200
	rec = doJSON(t, handler, http.MethodDelete, "/eureka/apps/user-service/user-1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("deregister known status = %d, want 200", rec.Code)
	}
	// Deregister unknown -> 404
	rec = doJSON(t, handler, http.MethodDelete, "/eureka/apps/user-service/user-1", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("deregister unknown status = %d, want 404", rec.Code)
	}
}

func TestStatusPageAndActuatorEndpoints(t *testing.T) {
	_, _, handler := newTestServer(t)

	rec := doJSON(t, handler, http.MethodPost, "/eureka/apps/inventory-service", `{
		"instanceId": "inv-1",
		"hostName": "inv-host",
		"ipAddr": "10.0.3.5",
		"port": 8083
	}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("register status = %d, want 204", rec.Code)
	}

	// HTML status page
	rec = doJSON(t, handler, http.MethodGet, "/", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("Content-Type = %q, want text/html", ct)
	}
	if !strings.Contains(rec.Body.String(), "INVENTORY-SERVICE") || !strings.Contains(rec.Body.String(), "inv-1") {
		t.Fatalf("status page missing app/instance info: %s", rec.Body.String())
	}

	// /actuator/health
	rec = doJSON(t, handler, http.MethodGet, "/actuator/health", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /actuator/health status = %d, want 200", rec.Code)
	}
	var health struct {
		Status     string `json:"status"`
		Components struct {
			Registry struct {
				Status  string `json:"status"`
				Details struct {
					Applications int `json:"applications"`
					Instances    int `json:"instances"`
				} `json:"details"`
			} `json:"registry"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatalf("decode health error: %v", err)
	}
	if health.Status != "UP" || health.Components.Registry.Status != "UP" ||
		health.Components.Registry.Details.Applications != 1 ||
		health.Components.Registry.Details.Instances != 1 {
		t.Fatalf("unexpected health response: %s", rec.Body.String())
	}

	// /actuator/health/liveness & readiness
	for _, p := range []string{"/actuator/health/liveness", "/actuator/health/readiness"} {
		rec = doJSON(t, handler, http.MethodGet, p, "")
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"UP"`) {
			t.Fatalf("GET %s status=%d body=%s", p, rec.Code, rec.Body.String())
		}
	}

	// /actuator/info
	rec = doJSON(t, handler, http.MethodGet, "/actuator/info", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /actuator/info status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"discovery-server"`) || !strings.Contains(rec.Body.String(), `"go"`) {
		t.Fatalf("unexpected info body: %s", rec.Body.String())
	}

	// /actuator/prometheus
	rec = doJSON(t, handler, http.MethodGet, "/actuator/prometheus", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /actuator/prometheus status = %d, want 200", rec.Code)
	}
	promBody := rec.Body.String()
	for _, expected := range []string{
		`discovery_registered_instances{application="discovery-server",service="discovery-server"} 1`,
		`http_server_requests_seconds_bucket{`,
		`application="discovery-server"`,
		`service="discovery-server"`,
		`le="0.01"`,
		`le="5"`,
	} {
		if !strings.Contains(promBody, expected) {
			t.Fatalf("prometheus output missing %q", expected)
		}
	}
}
