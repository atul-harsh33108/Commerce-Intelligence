package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/ecommerce/inventory-service/internal/config"
	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ActuatorHandler struct {
	cfgMgr     *config.Manager
	dbPingFn   func(ctx context.Context) error
	promH      http.Handler
	onRefresh  func(next *config.Config)
}

func NewActuatorHandler(
	cfgMgr *config.Manager,
	dbPingFn func(ctx context.Context) error,
	registry *prometheus.Registry,
	onRefresh func(next *config.Config),
) *ActuatorHandler {
	return &ActuatorHandler{
		cfgMgr:    cfgMgr,
		dbPingFn:  dbPingFn,
		promH:     promhttp.HandlerFor(registry, promhttp.HandlerOpts{}),
		onRefresh: onRefresh,
	}
}

func (h *ActuatorHandler) Health(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()

	dbStatus := "UP"
	overall := "UP"
	code := http.StatusOK
	if h.dbPingFn != nil {
		if err := h.dbPingFn(ctx); err != nil {
			dbStatus = "DOWN"
			overall = "DOWN"
			code = http.StatusServiceUnavailable
		}
	}
	c.JSON(code, gin.H{
		"status": overall,
		"components": gin.H{
			"db": gin.H{"status": dbStatus},
		},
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
		"app": gin.H{
			"name":    cfg.AppName,
			"profile": cfg.Profile,
			"runtime": "go",
		},
	})
}

func (h *ActuatorHandler) Env(c *gin.Context) {
	c.JSON(http.StatusOK, h.cfgMgr.Get().Redacted())
}

func (h *ActuatorHandler) Refresh(c *gin.Context) {
	next, err := h.cfgMgr.Refresh(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(
			http.StatusInternalServerError,
			"Internal Server Error",
			"Failed to refresh configuration: "+err.Error(),
			c.Request.URL.Path,
		))
		return
	}
	if h.onRefresh != nil {
		h.onRefresh(next)
	}
	c.JSON(http.StatusOK, []string{"app.outbox.enabled", "app.jwt.secret", "app.kafka"})
}
