package actuator

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ecommerce/user-service/internal/config"
)

// DBPinger checks database connectivity for health/readiness probes.
type DBPinger interface {
	PingContext(ctx context.Context) error
}

// RefreshFunc reloads configuration and updates dependent runtime state (e.g., JWT keys).
type RefreshFunc func(ctx context.Context) (*config.Config, error)

// Handler serves /actuator/* endpoints.
type Handler struct {
	configMgr *config.Manager
	registry  *prometheus.Registry
	db        DBPinger
	onRefresh RefreshFunc
}

func NewHandler(cfgMgr *config.Manager, reg *prometheus.Registry, db DBPinger, onRefresh RefreshFunc) *Handler {
	return &Handler{
		configMgr: cfgMgr,
		registry:  reg,
		db:        db,
		onRefresh: onRefresh,
	}
}

func (h *Handler) Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

func (h *Handler) Readiness(c *gin.Context) {
	dbStatus := h.checkDB(c.Request.Context())
	overall := "UP"
	code := http.StatusOK
	if dbStatus != "UP" {
		overall = "DOWN"
		code = http.StatusServiceUnavailable
	}
	c.JSON(code, gin.H{
		"status": overall,
		"components": gin.H{
			"db": gin.H{"status": dbStatus},
		},
	})
}

func (h *Handler) Health(c *gin.Context) {
	dbStatus := h.checkDB(c.Request.Context())
	overall := "UP"
	code := http.StatusOK
	if dbStatus != "UP" {
		overall = "DOWN"
		code = http.StatusServiceUnavailable
	}
	c.JSON(code, gin.H{
		"status": overall,
		"components": gin.H{
			"db":             gin.H{"status": dbStatus},
			"livenessState":  gin.H{"status": "UP"},
			"readinessState": gin.H{"status": dbStatus},
		},
	})
}

func (h *Handler) Prometheus() gin.HandlerFunc {
	if h.registry == nil {
		return func(c *gin.Context) {
			c.Status(http.StatusNotFound)
		}
	}
	return gin.WrapH(promhttp.HandlerFor(h.registry, promhttp.HandlerOpts{}))
}

func (h *Handler) Info(c *gin.Context) {
	profile := ""
	if h.configMgr != nil {
		profile = h.configMgr.Get().Profile
	}
	c.JSON(http.StatusOK, gin.H{
		"app": gin.H{
			"name":    config.AppName,
			"runtime": "go",
			"profile": profile,
		},
	})
}

func (h *Handler) Env(c *gin.Context) {
	if h.configMgr == nil {
		c.JSON(http.StatusOK, gin.H{})
		return
	}
	c.JSON(http.StatusOK, h.configMgr.Get().SafeEnv())
}

func (h *Handler) Refresh(c *gin.Context) {
	if h.onRefresh == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "refresh not configured"})
		return
	}
	cfg, err := h.onRefresh(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"status":  "refreshed",
		"profile": cfg.Profile,
	})
}

func (h *Handler) checkDB(parent context.Context) string {
	if h.db == nil {
		return "DOWN"
	}
	ctx, cancel := context.WithTimeout(parent, 1*time.Second)
	defer cancel()
	if err := h.db.PingContext(ctx); err != nil {
		return "DOWN"
	}
	return "UP"
}
