package server

import (
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"

	"github.com/ecommerce/config-server/internal/actuator"
	"github.com/ecommerce/config-server/internal/configstore"
	"github.com/ecommerce/config-server/internal/telemetry"
)

// ErrorResponse matches the platform-wide standard error envelope.
type ErrorResponse struct {
	Timestamp string `json:"timestamp"`
	Status    int    `json:"status"`
	Error     string `json:"error"`
	Message   string `json:"message"`
	Path      string `json:"path"`
}

// NewRouter constructs the Gin engine with tracing, Prometheus metrics, actuator routes,
// convenience root summary, and Spring Cloud Config endpoints.
func NewRouter(store *configstore.Store, env actuator.EnvSummary, metrics *actuator.Metrics) *gin.Engine {
	if metrics == nil {
		metrics = actuator.NewMetrics()
	}

	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(otelgin.Middleware(telemetry.ServiceName))
	r.Use(metrics.Middleware())

	actuator.Register(r, store, env, metrics)

	r.GET("/", func(c *gin.Context) {
		status := store.Status()
		files := status.Files
		if files == nil {
			files = []string{}
		}
		resp := gin.H{
			"service":    telemetry.ServiceName,
			"configRepo": status.Path,
			"files":      files,
		}
		if status.Err != nil {
			resp["error"] = status.Err.Error()
			c.JSON(http.StatusServiceUnavailable, resp)
			return
		}
		c.JSON(http.StatusOK, resp)
	})

	handleConfig := func(c *gin.Context) {
		appName := c.Param("application")
		profiles := configstore.ParseProfiles(c.Param("profiles"))
		label := c.Param("label")

		envResp, err := store.Resolve(appName, profiles, label)
		if err != nil {
			if errors.Is(err, configstore.ErrInvalidIdentifier) {
				writeError(c, http.StatusBadRequest, err.Error())
				return
			}
			writeError(c, http.StatusInternalServerError, err.Error())
			return
		}
		c.JSON(http.StatusOK, envResp)
	}

	r.GET("/:application/:profiles", handleConfig)
	r.GET("/:application/:profiles/:label", handleConfig)

	return r
}

func writeError(c *gin.Context, status int, msg string) {
	c.JSON(status, ErrorResponse{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Status:    status,
		Error:     http.StatusText(status),
		Message:   msg,
		Path:      c.Request.URL.Path,
	})
}
