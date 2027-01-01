package handler

import (
	"log/slog"
	"net/http"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/security"
	"github.com/ecommerce/catalog-service/internal/telemetry"
	"github.com/gin-gonic/gin"
)

type RouterOptions struct {
	ProductHandler  *ProductHandler
	ActuatorHandler *ActuatorHandler
	VerifierFn      func() *security.JWTVerifier
	Telemetry       *telemetry.Telemetry
	Logger          *slog.Logger
}

// NewRouter builds the Gin engine with exact public vs ADMIN route rules and error envelopes.
func NewRouter(opts RouterOptions) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(recoveryMiddleware(opts.Logger))
	if opts.Telemetry != nil {
		r.Use(opts.Telemetry.GinMiddleware())
	}
	r.Use(security.AuthParser(opts.VerifierFn))

	// Actuator routes: health, liveness, readiness, prometheus are public; others require ADMIN.
	if opts.ActuatorHandler != nil {
		r.GET("/actuator/health", opts.ActuatorHandler.Health)
		r.GET("/actuator/health/liveness", opts.ActuatorHandler.Liveness)
		r.GET("/actuator/health/readiness", opts.ActuatorHandler.Readiness)
		r.GET("/actuator/prometheus", opts.ActuatorHandler.Prometheus)

		adminActuator := r.Group("/actuator", security.RequireRole("ADMIN"))
		adminActuator.GET("/info", opts.ActuatorHandler.Info)
		adminActuator.GET("/env", opts.ActuatorHandler.Env)
		adminActuator.POST("/refresh", opts.ActuatorHandler.Refresh)
	}

	// Permit /error so internal error forwards never turn into 401.
	r.Any("/error", func(c *gin.Context) {
		writeError(c, http.StatusInternalServerError, "Internal Server Error", "An unexpected error occurred.")
	})

	// Product & category routes.
	if opts.ProductHandler != nil {
		r.GET("/api/categories", opts.ProductHandler.Categories)
		r.GET("/api/products", opts.ProductHandler.Browse)
		r.POST("/api/products/bulk", opts.ProductHandler.Bulk)
		r.GET("/api/products/key/:productKey", opts.ProductHandler.GetByKey)
		r.GET("/api/products/:id", opts.ProductHandler.GetByID)

		adminOnly := security.RequireRole("ADMIN")
		r.POST("/api/products", adminOnly, opts.ProductHandler.Create)
		r.PUT("/api/products/:id", adminOnly, opts.ProductHandler.Update)
		r.DELETE("/api/products/:id", adminOnly, opts.ProductHandler.Delete)
		r.POST("/api/products/reindex", adminOnly, opts.ProductHandler.Reindex)
	}

	r.NoRoute(func(c *gin.Context) {
		// Deny-by-default fallback matching Spring SecurityConfig.anyRequest().authenticated().
		if _, ok := security.GetClaims(c); !ok {
			writeError(c, http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized)
			return
		}
		writeError(c, http.StatusNotFound, "Not Found", "Resource not found.")
	})

	return r
}

func recoveryMiddleware(logger *slog.Logger) gin.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("panic recovered", "path", c.Request.URL.Path, "panic", rec)
				c.AbortWithStatusJSON(
					http.StatusInternalServerError,
					dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "An unexpected error occurred.", c.Request.URL.Path),
				)
			}
		}()
		c.Next()
	}
}
