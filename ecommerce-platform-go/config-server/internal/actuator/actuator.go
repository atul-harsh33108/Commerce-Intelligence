package actuator

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ecommerce/config-server/internal/configstore"
)

const serviceName = "config-server"

// SLOBuckets matches the platform-wide Prometheus histogram bucket boundaries (seconds).
var SLOBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5}

// EnvSummary holds non-secret runtime metadata exposed on /actuator/env.
type EnvSummary struct {
	ConfigRepo     string `json:"configRepo"`
	ServerPort     string `json:"serverPort"`
	ActiveProfiles string `json:"activeProfiles"`
}

// Metrics wraps the isolated Prometheus registry and HTTP request duration histogram.
type Metrics struct {
	Registry     *prometheus.Registry
	RequestTimer *prometheus.HistogramVec
}

// NewMetrics creates a fresh Prometheus registry with Go/process collectors and
// the http_server_requests_seconds histogram.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	timer := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_server_requests_seconds",
			Help:    "HTTP server request duration in seconds.",
			Buckets: SLOBuckets,
		},
		[]string{"application", "service", "method", "path", "status"},
	)
	reg.MustRegister(timer)

	return &Metrics{
		Registry:     reg,
		RequestTimer: timer,
	}
}

// Middleware records HTTP request durations into http_server_requests_seconds.
func (m *Metrics) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start).Seconds()

		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		m.RequestTimer.WithLabelValues(
			serviceName,
			serviceName,
			c.Request.Method,
			path,
			strconv.Itoa(c.Writer.Status()),
		).Observe(elapsed)
	}
}

// Register attaches all /actuator endpoints to the given Gin router.
func Register(r *gin.Engine, store *configstore.Store, env EnvSummary, metrics *Metrics) {
	act := r.Group("/actuator")
	{
		act.GET("/health", func(c *gin.Context) {
			status, code := buildRepoHealth(store)
			c.JSON(code, status)
		})

		act.GET("/health/liveness", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"status": "UP"})
		})

		act.GET("/health/readiness", func(c *gin.Context) {
			status, code := buildRepoHealth(store)
			c.JSON(code, status)
		})

		act.GET("/info", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{
				"app": gin.H{
					"name":    serviceName,
					"runtime": "go",
				},
			})
		})

		act.GET("/env", func(c *gin.Context) {
			c.JSON(http.StatusOK, env)
		})

		act.GET("/prometheus", gin.WrapH(promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{})))
	}
}

func buildRepoHealth(store *configstore.Store) (gin.H, int) {
	repoStatus := store.Status()
	if repoStatus.Err != nil {
		return gin.H{
			"status": "DOWN",
			"components": gin.H{
				"configRepo": gin.H{
					"status": "DOWN",
					"details": gin.H{
						"path":  repoStatus.Path,
						"error": repoStatus.Err.Error(),
					},
				},
			},
		}, http.StatusServiceUnavailable
	}

	return gin.H{
		"status": "UP",
		"components": gin.H{
			"configRepo": gin.H{
				"status": "UP",
				"details": gin.H{
					"path":  repoStatus.Path,
					"files": len(repoStatus.Files),
				},
			},
		},
	}, http.StatusOK
}
