package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/ecommerce/payment-service/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// DBPinger checks Postgres connectivity for /actuator/health and /readiness.
type DBPinger interface {
	PingContext(ctx context.Context) error
}

// ActuatorHandler serves public health/metrics and ADMIN-only info/env/refresh endpoints.
type ActuatorHandler struct {
	cfgMgr   *config.Manager
	db       DBPinger
	registry *prometheus.Registry
	refresh  func(ctx context.Context) (*config.Config, error)
}

func NewActuatorHandler(cfgMgr *config.Manager, db DBPinger, registry *prometheus.Registry, refreshFn func(ctx context.Context) (*config.Config, error)) *ActuatorHandler {
	return &ActuatorHandler{
		cfgMgr:   cfgMgr,
		db:       db,
		registry: registry,
		refresh:  refreshFn,
	}
}

func (h *ActuatorHandler) Health(c *gin.Context) {
	status := "UP"
	code := http.StatusOK
	components := map[string]any{}

	if h.db != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		err := h.db.PingContext(ctx)
		cancel()
		if err != nil {
			status = "DOWN"
			code = http.StatusServiceUnavailable
			components["db"] = map[string]any{
				"status":  "DOWN",
				"details": map[string]any{"error": err.Error()},
			}
		} else {
			components["db"] = map[string]any{
				"status":  "UP",
				"details": map[string]any{"database": "PostgreSQL"},
			}
		}
	}

	c.JSON(code, gin.H{
		"status":     status,
		"components": components,
	})
}

func (h *ActuatorHandler) Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

func (h *ActuatorHandler) Readiness(c *gin.Context) {
	if h.db != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		err := h.db.PingContext(ctx)
		cancel()
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "DOWN", "error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

func (h *ActuatorHandler) Prometheus() gin.HandlerFunc {
	handler := promhttp.HandlerFor(h.registry, promhttp.HandlerOpts{})
	return func(c *gin.Context) {
		handler.ServeHTTP(c.Writer, c.Request)
	}
}

func (h *ActuatorHandler) Info(c *gin.Context) {
	cfg := h.cfgMgr.Get()
	c.JSON(http.StatusOK, gin.H{
		"app":     cfg.AppName,
		"profile": cfg.Profile,
	})
}

func (h *ActuatorHandler) Env(c *gin.Context) {
	c.JSON(http.StatusOK, h.cfgMgr.Get().SafeEnv())
}

func (h *ActuatorHandler) Refresh(c *gin.Context) {
	if h.refresh == nil {
		c.JSON(http.StatusOK, gin.H{"refreshed": false, "keys": []string{}})
		return
	}
	next, err := h.refresh(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"refreshed":   true,
		"profile":     next.Profile,
		"failureRate": next.Payment.FailureRate,
		"latency":     next.Payment.Latency.String(),
	})
}
