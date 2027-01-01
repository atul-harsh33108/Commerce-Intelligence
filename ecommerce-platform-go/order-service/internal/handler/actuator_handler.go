package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/telemetry"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"gorm.io/gorm"
)

type ActuatorHandler struct {
	db          *gorm.DB
	cfgMgr      *config.Manager
	metrics     *telemetry.Metrics
	catalogCB   *client.CircuitBreaker
	inventoryCB *client.CircuitBreaker
	promHandler http.Handler
	onRefresh   func(*config.Config)
}

func NewActuatorHandler(
	db *gorm.DB,
	cfgMgr *config.Manager,
	metrics *telemetry.Metrics,
	catalogCB *client.CircuitBreaker,
	inventoryCB *client.CircuitBreaker,
	onRefresh func(*config.Config),
) *ActuatorHandler {
	var ph http.Handler
	if metrics != nil && metrics.Registry != nil {
		ph = promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{})
	} else {
		ph = promhttp.Handler()
	}
	return &ActuatorHandler{
		db:          db,
		cfgMgr:      cfgMgr,
		metrics:     metrics,
		catalogCB:   catalogCB,
		inventoryCB: inventoryCB,
		promHandler: ph,
		onRefresh:   onRefresh,
	}
}

func (h *ActuatorHandler) Health(c *gin.Context) {
	status := "UP"
	components := map[string]any{}

	dbStatus := "UP"
	if h.db != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		sqlDB, err := h.db.DB()
		if err != nil || sqlDB.PingContext(ctx) != nil {
			dbStatus = "DOWN"
			status = "DOWN"
		}
	}
	components["db"] = map[string]any{"status": dbStatus}

	cbDetails := map[string]any{}
	if h.catalogCB != nil {
		cbDetails["catalog"] = h.catalogCB.HealthSnapshot()
	}
	if h.inventoryCB != nil {
		cbDetails["inventory"] = h.inventoryCB.HealthSnapshot()
	}
	cbStatus := "UP"
	for _, v := range cbDetails {
		if m, ok := v.(map[string]any); ok {
			if m["state"] == string(client.StateOpen) {
				cbStatus = "DOWN"
			}
		}
	}
	components["circuitBreakers"] = map[string]any{
		"status":  cbStatus,
		"details": cbDetails,
	}

	httpCode := http.StatusOK
	if status != "UP" {
		httpCode = http.StatusServiceUnavailable
	}
	c.JSON(httpCode, gin.H{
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
		defer cancel()
		sqlDB, err := h.db.DB()
		if err != nil || sqlDB.PingContext(ctx) != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "DOWN"})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

func (h *ActuatorHandler) Prometheus(c *gin.Context) {
	if h.metrics != nil && h.db != nil {
		if sqlDB, err := h.db.DB(); err == nil {
			h.metrics.DBInUse.Set(float64(sqlDB.Stats().InUse))
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		if cnt, err := outbox.PendingCount(ctx, h.db); err == nil {
			h.metrics.OutboxPend.Set(float64(cnt))
		}
		cancel()
	}
	h.promHandler.ServeHTTP(c.Writer, c.Request)
}

func (h *ActuatorHandler) Info(c *gin.Context) {
	profile := "dev"
	if h.cfgMgr != nil {
		profile = h.cfgMgr.Get().Profile
	}
	c.JSON(http.StatusOK, gin.H{
		"app":     telemetry.ServiceName,
		"profile": profile,
	})
}

func (h *ActuatorHandler) Env(c *gin.Context) {
	if h.cfgMgr == nil {
		c.JSON(http.StatusOK, gin.H{})
		return
	}
	c.JSON(http.StatusOK, h.cfgMgr.Get().SafeEnv())
}

func (h *ActuatorHandler) Refresh(c *gin.Context) {
	if h.cfgMgr == nil {
		c.JSON(http.StatusOK, gin.H{"refreshed": false})
		return
	}
	next, err := h.cfgMgr.Refresh(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.onRefresh != nil {
		h.onRefresh(next)
	}
	c.JSON(http.StatusOK, gin.H{"refreshed": true, "profile": next.Profile})
}
