package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/ecommerce/config-server/internal/actuator"
	"github.com/ecommerce/config-server/internal/configstore"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestConfigAndActuatorEndpoints(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, dir, "application.yml", "app:\n  jwt:\n    issuer: ecommerce\n")
	mustWrite(t, dir, "order-service.yml", "server:\n  port: 8084\napp:\n  jwt:\n    issuer: wrong\n")
	mustWrite(t, dir, "application-dev.yml", "app:\n  jwt:\n    issuer: from-dev\n")

	store := configstore.New(dir)
	env := actuator.EnvSummary{
		ConfigRepo:     store.RepoDir(),
		ServerPort:     "8888",
		ActiveProfiles: "native",
	}
	router := NewRouter(store, env, actuator.NewMetrics())

	// GET /
	w := perform(router, http.MethodGet, "/")
	if w.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", w.Code)
	}
	var root map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &root); err != nil {
		t.Fatalf("decode /: %v", err)
	}
	if root["service"] != "config-server" {
		t.Fatalf("GET / service = %v", root["service"])
	}
	if len(root["files"].([]any)) != 3 {
		t.Fatalf("GET / files = %v, want 3 files", root["files"])
	}

	// GET /order-service/dev (default label = main)
	w = perform(router, http.MethodGet, "/order-service/dev")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /order-service/dev status = %d, want 200", w.Code)
	}
	var envResp configstore.EnvironmentResponse
	if err := json.Unmarshal(w.Body.Bytes(), &envResp); err != nil {
		t.Fatalf("decode config resp: %v", err)
	}
	if envResp.Name != "order-service" || envResp.Label != "main" {
		t.Fatalf("unexpected header fields: %+v", envResp)
	}
	if len(envResp.PropertySources) != 3 {
		t.Fatalf("propertySources len = %d, want 3", len(envResp.PropertySources))
	}
	issuer := envResp.Merged["app"].(map[string]any)["jwt"].(map[string]any)["issuer"]
	if issuer != "from-dev" {
		t.Fatalf("merged issuer = %v, want from-dev", issuer)
	}

	// GET /order-service/dev/custom-label
	w = perform(router, http.MethodGet, "/order-service/dev/custom-label")
	if w.Code != http.StatusOK {
		t.Fatalf("GET with label status = %d, want 200", w.Code)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &envResp); err != nil {
		t.Fatalf("decode labeled resp: %v", err)
	}
	if envResp.Label != "custom-label" {
		t.Fatalf("label = %q, want custom-label", envResp.Label)
	}

	// GET /actuator/health
	w = perform(router, http.MethodGet, "/actuator/health")
	if w.Code != http.StatusOK {
		t.Fatalf("health status = %d, want 200", w.Code)
	}
	var health map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &health); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if health["status"] != "UP" {
		t.Fatalf("health status = %v, want UP", health["status"])
	}
	filesCount := health["components"].(map[string]any)["configRepo"].(map[string]any)["details"].(map[string]any)["files"]
	if filesCount != float64(3) {
		t.Fatalf("health files = %v, want 3", filesCount)
	}

	// GET /actuator/health/liveness
	w = perform(router, http.MethodGet, "/actuator/health/liveness")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"UP"`) {
		t.Fatalf("liveness = %d %s", w.Code, w.Body.String())
	}

	// GET /actuator/health/readiness
	w = perform(router, http.MethodGet, "/actuator/health/readiness")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"UP"`) {
		t.Fatalf("readiness = %d %s", w.Code, w.Body.String())
	}

	// GET /actuator/info
	w = perform(router, http.MethodGet, "/actuator/info")
	if w.Code != http.StatusOK {
		t.Fatalf("info status = %d", w.Code)
	}
	var info map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode info: %v", err)
	}
	appInfo := info["app"].(map[string]any)
	if appInfo["name"] != "config-server" || appInfo["runtime"] != "go" {
		t.Fatalf("unexpected info payload: %#v", info)
	}

	// GET /actuator/env
	w = perform(router, http.MethodGet, "/actuator/env")
	if w.Code != http.StatusOK {
		t.Fatalf("env status = %d", w.Code)
	}
	var envOut actuator.EnvSummary
	if err := json.Unmarshal(w.Body.Bytes(), &envOut); err != nil {
		t.Fatalf("decode env: %v", err)
	}
	if envOut != env {
		t.Fatalf("env = %+v, want %+v", envOut, env)
	}

	// GET /actuator/prometheus (after serving requests above so histogram series are populated)
	w = perform(router, http.MethodGet, "/actuator/prometheus")
	if w.Code != http.StatusOK {
		t.Fatalf("prometheus status = %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		"http_server_requests_seconds_bucket",
		`application="config-server"`,
		`service="config-server"`,
		`le="0.01"`,
		`le="0.025"`,
		`le="0.05"`,
		`le="0.1"`,
		`le="0.25"`,
		`le="0.5"`,
		`le="1"`,
		`le="3"`,
		`le="5"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("prometheus output missing %q", want)
		}
	}
}

func TestActuatorHealthDownWhenDirMissing(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	store := configstore.New(missingDir)
	env := actuator.EnvSummary{
		ConfigRepo:     store.RepoDir(),
		ServerPort:     "8888",
		ActiveProfiles: "native",
	}
	router := NewRouter(store, env, actuator.NewMetrics())

	// Liveness MUST remain 200 UP even when CONFIG_REPO is missing.
	w := perform(router, http.MethodGet, "/actuator/health/liveness")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"UP"`) {
		t.Fatalf("liveness = %d %s, want 200 UP", w.Code, w.Body.String())
	}

	// Health and readiness MUST return 503 DOWN.
	for _, path := range []string{"/actuator/health", "/actuator/health/readiness"} {
		w = perform(router, http.MethodGet, path)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status = %d, want 503", path, w.Code)
		}
		if !strings.Contains(w.Body.String(), `"DOWN"`) {
			t.Fatalf("%s body = %s, want DOWN", path, w.Body.String())
		}
	}

	// Root summary also returns 503.
	w = perform(router, http.MethodGet, "/")
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET / status = %d, want 503", w.Code)
	}
}

func TestInvalidIdentifierReturns400(t *testing.T) {
	dir := t.TempDir()
	router := NewRouter(configstore.New(dir), actuator.EnvSummary{ConfigRepo: dir}, actuator.NewMetrics())
	w := perform(router, http.MethodGet, "/foo..bar/dev")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	var errResp ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode error resp: %v", err)
	}
	if errResp.Status != http.StatusBadRequest || errResp.Error != "Bad Request" {
		t.Fatalf("unexpected ErrorResponse: %+v", errResp)
	}
}

func perform(r *gin.Engine, method, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func mustWrite(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}
