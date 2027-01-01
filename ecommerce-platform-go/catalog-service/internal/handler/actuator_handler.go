package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/ecommerce/catalog-service/internal/config"
	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type HealthChecker func(ctx context.Context) error

type ActuatorHandler struct {
	cfgMgr    *config.Manager
	dbPing    HealthChecker
	redisPing HealthChecker
	promH     http.Handler
	onRefresh func(next *config.Config)
}

func NewActuatorHandler(
	cfgMgr *config.Manager,
	dbPing HealthChecker,
	redisPing HealthChecker,
	registry *prometheus.Registry,
	onRefresh func(next *config.Config),
) *ActuatorHandler {
	var promH http.Handler
	if registry != nil {
		promH = promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
	} else {
		promH = promhttp.Handler()
	}
	return &ActuatorHandler{
		cfgMgr:    cfgMgr,
		dbPing:    dbPing,
		redisPing: redisPing,
		promH:     promH,
		onRefresh: onRefresh,
	}
}

func (h *ActuatorHandler) Health(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()

	components := make(map[string]any)
	overall := "UP"
	statusCode := http.StatusOK

	if h.dbPing != nil {
		if err := h.dbPing(ctx); err != nil {
			overall = "DOWN"
			statusCode = http.StatusServiceUnavailable
			components["db"] = map[string]any{"status": "DOWN", "details": map[string]any{"error": err.Error()}}
		} else {
			components["db"] = map[string]any{"status": "UP"}
		}
	}

	if h.redisPing != nil {
		if err := h.redisPing(ctx); err != nil {
			if overall == "UP" {
				overall = "DOWN"
				statusCode = http.StatusServiceUnavailable
			}
			components["redis"] = map[string]any{"status": "DOWN", "details": map[string]any{"error": err.Error()}}
		} else {
			components["redis"] = map[string]any{"status": "UP"}
		}
	}

	c.JSON(statusCode, gin.H{
		"status":     overall,
		"components": components,
	})
}

func (h *ActuatorHandler) Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

func (h *ActuatorHandler) Readiness(c *gin.Context) {
	h.Health(c)
}

func (h *ActuatorHandler) Prometheus(c *gin.Context) {
	h.promH.ServeHTTP(c.Writer, c.Request)
}

func (h *ActuatorHandler) Info(c *gin.Context) {
	cfg := h.cfgMgr.Get()
	c.JSON(http.StatusOK, gin.H{
		"app": map[string]any{
			"name":    cfg.AppName,
			"profile": cfg.Profile,
			"runtime": "go",
		},
	})
}

func (h *ActuatorHandler) Env(c *gin.Context) {
	c.JSON(http.StatusOK, h.cfgMgr.Get().SafeEnv())
}

func (h *ActuatorHandler) Refresh(c *gin.Context) {
	next, err := h.cfgMgr.Refresh(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError,
			dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", err.Error(), c.Request.URL.Path))
		return
	}
	if h.onRefresh != nil {
		h.onRefresh(next)
	}
	c.JSON(http.StatusOK, gin.H{
		"status":  "refreshed",
		"profile": next.Profile,
	})
}
