package server

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/discovery"
	"github.com/ecommerce/api-gateway/internal/management"
	"github.com/ecommerce/api-gateway/internal/proxy"
	"github.com/ecommerce/api-gateway/internal/ratelimit"
	"github.com/ecommerce/api-gateway/internal/security"
	"github.com/ecommerce/api-gateway/internal/telemetry"
)

// Gateway composes the traffic (:8080) and management (:9090) handlers with atomic refresh.
type Gateway struct {
	ConfigMgr  *config.Manager
	Telemetry  *telemetry.Telemetry
	Discovery  discovery.Resolver
	Limiter    ratelimit.Limiter
	RedisPing  management.RedisPinger
	AuthFilter *security.EdgeAuthFilter
	Router     *proxy.Router
	Logger     *slog.Logger

	TrafficHandler    http.Handler
	ManagementHandler http.Handler
}

// NewGateway wires middleware in exact order:
//  1. OTel W3C Tracing + Prometheus Metrics
//  2. CORS (runs before auth so OPTIONS preflight without token succeeds)
//  3. EdgeAuthenticationFilter (strips X-Auth-*, enforces public allowlist, verifies JWT)
//  4. Route Matcher & Reverse Proxy (with Redis Lua rate limiter on user-service)
func NewGateway(
	cfgMgr *config.Manager,
	tel *telemetry.Telemetry,
	resolver discovery.Resolver,
	limiter ratelimit.Limiter,
	redisPing management.RedisPinger,
	logger *slog.Logger,
) (*Gateway, error) {
	if logger == nil {
		logger = slog.Default()
	}
	cfg := cfgMgr.Get()

	verifier, err := security.NewJWTVerifier(cfg.JWT.Secret, cfg.JWT.Issuer)
	if err != nil {
		return nil, fmt.Errorf("init JWT verifier: %w", err)
	}
	authFilter := security.NewEdgeAuthFilter(verifier, logger)

	router, err := proxy.NewRouter(cfg, resolver, limiter, logger)
	if err != nil {
		return nil, fmt.Errorf("init proxy router: %w", err)
	}

	g := &Gateway{
		ConfigMgr:  cfgMgr,
		Telemetry:  tel,
		Discovery:  resolver,
		Limiter:    limiter,
		RedisPing:  redisPing,
		AuthFilter: authFilter,
		Router:     router,
		Logger:     logger,
	}

	// Build traffic chain strictly inside-out:
	// Telemetry -> CORS -> EdgeAuthFilter -> Router
	corsMW := security.CORSMiddleware(func() config.CORSConfig {
		return cfgMgr.Get().CORS
	})
	var traffic http.Handler = router
	traffic = authFilter.Wrap(traffic)
	traffic = corsMW(traffic)
	if tel != nil {
		traffic = tel.Middleware(traffic)
	}
	g.TrafficHandler = traffic

	var reg *prometheus.Registry
	if tel != nil {
		reg = tel.Registry
	}
	g.ManagementHandler = management.NewHandler(management.Dependencies{
		Config:    cfgMgr,
		Registry:  reg,
		Redis:     redisPing,
		Routes:    router,
		Refresher: g,
	})

	return g, nil
}

// Refresh reloads config from config-server and atomically updates JWT verifier & routes.
func (g *Gateway) Refresh(ctx context.Context) (*config.Config, error) {
	next, err := g.ConfigMgr.Refresh(ctx)
	if err != nil {
		return nil, err
	}
	verifier, err := security.NewJWTVerifier(next.JWT.Secret, next.JWT.Issuer)
	if err != nil {
		return nil, err
	}
	if err := g.Router.Update(next); err != nil {
		return nil, err
	}
	g.AuthFilter.SetVerifier(verifier)
	g.Logger.Info("configuration refreshed", "profile", next.Profile, "routes", len(next.Routes))
	return next, nil
}
