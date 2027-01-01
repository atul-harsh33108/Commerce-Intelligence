package app

import (
	"net/http"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/dto"
	"github.com/ecommerce/order-service/internal/handler"
	"github.com/ecommerce/order-service/internal/security"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/ecommerce/order-service/internal/telemetry"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

type RouterDeps struct {
	DB          *gorm.DB
	CfgMgr      *config.Manager
	OrderSvc    *service.OrderService
	VerifierFn  func() *security.JWTVerifier
	Metrics     *telemetry.Metrics
	Tracer      trace.Tracer
	CatalogCB   *client.CircuitBreaker
	InventoryCB *client.CircuitBreaker
	OnRefresh   func(*config.Config)
}

// NewRouter builds the Gin engine with exact route matching, JWT parsing, OTel tracing,
// Prometheus metrics, and actuator endpoints.
func NewRouter(deps RouterDeps) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(telemetry.HTTPMiddleware(deps.Tracer, deps.Metrics))
	r.Use(security.AuthParser(deps.VerifierFn))

	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, dto.NewErrorResponse(http.StatusNotFound, "Not Found", "No endpoint for "+c.Request.Method+" "+c.Request.URL.Path, c.Request.URL.Path))
	})

	ah := handler.NewActuatorHandler(deps.DB, deps.CfgMgr, deps.Metrics, deps.CatalogCB, deps.InventoryCB, deps.OnRefresh)
	r.GET("/actuator/health", ah.Health)
	r.GET("/actuator/health/liveness", ah.Liveness)
	r.GET("/actuator/health/readiness", ah.Readiness)
	r.GET("/actuator/prometheus", ah.Prometheus)
	r.GET("/error", func(c *gin.Context) {
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "An error occurred.", c.Request.URL.Path))
	})

	adminAct := r.Group("/actuator")
	adminAct.Use(security.RequireRole("ADMIN"))
	adminAct.GET("/info", ah.Info)
	adminAct.GET("/env", ah.Env)
	adminAct.POST("/refresh", ah.Refresh)

	oh := handler.NewOrderHandler(deps.OrderSvc)

	// Register order routes cleanly:
	// Gin supports static routes (/me, /key/:orderKey/...) alongside /:id without conflict.
	orders := r.Group("/api/orders")
	{
		orders.POST("", security.RequireRole("USER", "ADMIN"), oh.Place)
		orders.GET("/me", security.RequireRole("USER", "ADMIN"), oh.ListMine)
		orders.GET("/key/:orderKey", security.RequireRole("USER", "ADMIN"), oh.GetByOrderKey)
		orders.POST("/key/:orderKey/confirm", security.RequireRole("ADMIN"), oh.Confirm)
		orders.POST("/key/:orderKey/cancel", security.RequireRole("USER", "ADMIN"), oh.Cancel)
		orders.GET("/:id", security.RequireRole("USER", "ADMIN"), oh.GetByID)
	}

	return r
}
