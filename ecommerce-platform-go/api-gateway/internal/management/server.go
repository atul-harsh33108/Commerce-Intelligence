package management

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ecommerce/api-gateway/internal/config"
)

// RedisPinger abstracts Redis connectivity check for health endpoints.
type RedisPinger interface {
	Ping(ctx context.Context) error
}

// Refresher triggers a hot config reload from config-server.
type Refresher interface {
	Refresh(ctx context.Context) (*config.Config, error)
}

// RouteLister returns the live route table.
type RouteLister interface {
	Routes() []config.RouteConfig
}

// Dependencies supplies all hooks required by the isolated :9090 management server.
type Dependencies struct {
	Config    *config.Manager
	Registry  *prometheus.Registry
	Redis     RedisPinger
	Routes    RouteLister
	Refresher Refresher
}

// NewHandler creates the HTTP mux for the isolated management port (:9090).
func NewHandler(deps Dependencies) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /actuator/health/liveness", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "UP"})
	})

	mux.HandleFunc("GET /actuator/health/readiness", func(w http.ResponseWriter, r *http.Request) {
		redisStatus := checkRedis(r.Context(), deps.Redis)
		overall := "UP"
		code := http.StatusOK
		if redisStatus != "UP" {
			overall = "DOWN"
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, map[string]any{
			"status": overall,
			"components": map[string]any{
				"redis": map[string]any{"status": redisStatus},
			},
		})
	})

	mux.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, r *http.Request) {
		redisStatus := checkRedis(r.Context(), deps.Redis)
		overall := "UP"
		code := http.StatusOK
		if redisStatus != "UP" {
			overall = "DOWN"
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, map[string]any{
			"status": overall,
			"components": map[string]any{
				"redis":          map[string]any{"status": redisStatus},
				"livenessState":  map[string]any{"status": "UP"},
				"readinessState": map[string]any{"status": redisStatus},
			},
		})
	})

	mux.HandleFunc("GET /actuator/info", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"app": map[string]any{
				"name":    config.AppName,
				"runtime": "go",
			},
		})
	})

	mux.HandleFunc("GET /actuator/env", func(w http.ResponseWriter, r *http.Request) {
		if deps.Config == nil {
			writeJSON(w, http.StatusOK, map[string]any{})
			return
		}
		writeJSON(w, http.StatusOK, deps.Config.Get().SafeEnv())
	})

	if deps.Registry != nil {
		mux.Handle("GET /actuator/prometheus", promhttp.HandlerFor(deps.Registry, promhttp.HandlerOpts{}))
	} else {
		mux.HandleFunc("GET /actuator/prometheus", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
	}

	mux.HandleFunc("GET /actuator/gateway/routes", func(w http.ResponseWriter, r *http.Request) {
		var routes []config.RouteConfig
		if deps.Routes != nil {
			routes = deps.Routes.Routes()
		}
		if routes == nil {
			routes = []config.RouteConfig{}
		}
		writeJSON(w, http.StatusOK, routes)
	})

	mux.HandleFunc("POST /actuator/refresh", func(w http.ResponseWriter, r *http.Request) {
		if deps.Refresher == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "refresh not configured"})
			return
		}
		cfg, err := deps.Refresher.Refresh(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "refreshed",
			"profile":    cfg.Profile,
			"routeCount": len(cfg.Routes),
		})
	})

	return mux
}

func checkRedis(parent context.Context, pinger RedisPinger) string {
	if pinger == nil {
		return "DOWN"
	}
	ctx, cancel := context.WithTimeout(parent, 500*time.Millisecond)
	defer cancel()
	if err := pinger.Ping(ctx); err != nil {
		return "DOWN"
	}
	return "UP"
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
