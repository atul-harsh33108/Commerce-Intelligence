package actuator

import (
	"net/http"
	"strconv"
	"time"

	"github.com/ecommerce/discovery-server/internal/registry"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// SLOBuckets matches the platform-wide Prometheus histogram bucket layout.
var SLOBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5}

// Metrics holds the service's Prometheus registry and request histogram.
type Metrics struct {
	promReg         *prometheus.Registry
	requestDuration *prometheus.HistogramVec
}

// NewMetrics initializes an isolated Prometheus registry exposing Go/process stats,
// http_server_requests_seconds, and the live discovery_registered_instances gauge.
func NewMetrics(serviceName string, reg *registry.Registry) *Metrics {
	promReg := prometheus.NewRegistry()
	promReg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	requestDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_server_requests_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: SLOBuckets,
			ConstLabels: prometheus.Labels{
				"application": serviceName,
				"service":     serviceName,
			},
		},
		[]string{"method", "path", "status"},
	)
	promReg.MustRegister(requestDuration)

	instancesGauge := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "discovery_registered_instances",
			Help: "Live count of service instances registered in discovery-server.",
			ConstLabels: prometheus.Labels{
				"application": serviceName,
				"service":     serviceName,
			},
		},
		func() float64 {
			return float64(reg.InstanceCount())
		},
	)
	promReg.MustRegister(instancesGauge)

	return &Metrics{
		promReg:         promReg,
		requestDuration: requestDuration,
	}
}

// Middleware records request latency and status code into http_server_requests_seconds.
func (m *Metrics) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		status := strconv.Itoa(c.Writer.Status())
		m.requestDuration.WithLabelValues(c.Request.Method, path, status).Observe(time.Since(start).Seconds())
	}
}

// RegisterRoutes mounts the actuator health, info, and prometheus endpoints.
func RegisterRoutes(r gin.IRoutes, serviceName string, reg *registry.Registry, metrics *Metrics) {
	r.GET("/actuator/health", func(c *gin.Context) {
		apps, instances := reg.Stats()
		c.JSON(http.StatusOK, gin.H{
			"status": "UP",
			"components": gin.H{
				"registry": gin.H{
					"status": "UP",
					"details": gin.H{
						"applications": apps,
						"instances":    instances,
					},
				},
			},
		})
	})

	r.GET("/actuator/health/liveness", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "UP"})
	})

	r.GET("/actuator/health/readiness", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "UP"})
	})

	r.GET("/actuator/info", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"app": gin.H{
				"name":    serviceName,
				"runtime": "go",
			},
		})
	})

	promHandler := promhttp.HandlerFor(metrics.promReg, promhttp.HandlerOpts{})
	r.GET("/actuator/prometheus", gin.WrapH(promHandler))
}
