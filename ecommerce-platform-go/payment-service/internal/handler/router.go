package handler

import (
	"github.com/ecommerce/payment-service/internal/security"
	"github.com/ecommerce/payment-service/internal/telemetry"
	"github.com/gin-gonic/gin"
)

// NewRouter wires middleware, actuator endpoints, and /api/payments routes with exact RBAC.
func NewRouter(
	paymentHandler *PaymentHandler,
	actuatorHandler *ActuatorHandler,
	verifierFn func() *security.JWTVerifier,
	tel *telemetry.Telemetry,
) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery())
	if tel != nil {
		r.Use(tel.GinMiddleware())
	}
	r.Use(security.AuthParser(verifierFn))

	// Public actuator endpoints.
	if actuatorHandler != nil {
		r.GET("/actuator/health", actuatorHandler.Health)
		r.GET("/actuator/health/liveness", actuatorHandler.Liveness)
		r.GET("/actuator/health/readiness", actuatorHandler.Readiness)
		r.GET("/actuator/prometheus", actuatorHandler.Prometheus())

		adminActuator := r.Group("/actuator")
		adminActuator.Use(security.RequireRole("ADMIN"))
		adminActuator.GET("/info", actuatorHandler.Info)
		adminActuator.GET("/env", actuatorHandler.Env)
		adminActuator.POST("/refresh", actuatorHandler.Refresh)
	}

	// Payment API routes.
	if paymentHandler != nil {
		api := r.Group("/api/payments")
		api.POST("", security.RequireRole("USER", "ADMIN"), paymentHandler.Pay)
		api.GET("/order/:orderKey", security.RequireRole("USER", "ADMIN"), paymentHandler.GetByOrder)
		api.POST("/order/:orderKey/refund", security.RequireRole("ADMIN"), paymentHandler.Refund)
	}

	return r
}
