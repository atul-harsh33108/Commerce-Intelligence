package handler

import (
	"log/slog"
	"net/http"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/ecommerce/inventory-service/internal/security"
	"github.com/ecommerce/inventory-service/internal/telemetry"
	"github.com/gin-gonic/gin"
)

type RouterOptions struct {
	InventoryHandler *InventoryHandler
	ActuatorHandler  *ActuatorHandler
	VerifierFn       func() *security.JWTVerifier
	Telemetry        *telemetry.Telemetry
	Logger           *slog.Logger
}

func NewRouter(opts RouterOptions) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	if opts.Telemetry != nil {
		r.Use(opts.Telemetry.Middleware())
	}
	r.Use(security.AuthParser(opts.VerifierFn))

	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, dto.NewErrorResponse(
			http.StatusNotFound,
			"Not Found",
			"No handler found for "+c.Request.Method+" "+c.Request.URL.Path,
			c.Request.URL.Path,
		))
	})

	if opts.ActuatorHandler != nil {
		act := opts.ActuatorHandler
		r.GET("/actuator/health", act.Health)
		r.GET("/actuator/health/liveness", act.Liveness)
		r.GET("/actuator/health/readiness", act.Readiness)
		r.GET("/actuator/prometheus", act.Prometheus)

		adminAct := r.Group("/actuator")
		adminAct.Use(security.RequireRole("ADMIN"))
		adminAct.GET("/info", act.Info)
		adminAct.GET("/env", act.Env)
		adminAct.POST("/refresh", act.Refresh)
	}

	if opts.InventoryHandler != nil {
		inv := opts.InventoryHandler
		api := r.Group("/api/inventory")
		api.GET("", inv.GetStockBatch)
		api.GET("/:productKey", inv.GetStock)

		protected := api.Group("")
		protected.Use(security.RequireRole("USER", "ADMIN"))
		protected.POST("/reserve", inv.Reserve)
		protected.POST("/release/:orderKey", inv.Release)
		protected.POST("/confirm/:orderKey", inv.Confirm)
	}

	return r
}
