package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/discovery"
	"github.com/ecommerce/api-gateway/internal/ratelimit"
	"github.com/ecommerce/api-gateway/internal/server"
	"github.com/ecommerce/api-gateway/internal/telemetry"
)

type redisPinger struct {
	client *redis.Client
}

func (p redisPinger) Ping(ctx context.Context) error {
	return p.client.Ping(ctx).Err()
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})).With("service", config.AppName)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	loader := config.NewConfigServerLoader(logger)
	initialCfg, err := loader.Load(ctx)
	if err != nil {
		logger.Error("failed to fetch configuration from config-server", "err", err)
		os.Exit(1)
	}
	cfgMgr, err := config.NewManager(initialCfg, loader)
	if err != nil {
		logger.Error("invalid gateway configuration", "err", err)
		os.Exit(1)
	}
	cfg := cfgMgr.Get()

	tel := telemetry.New(cfg.AppName, cfg.ZipkinEndpoint, logger)
	defer func() {
		sdCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := tel.Shutdown(sdCtx); err != nil {
			logger.Warn("telemetry shutdown error", "err", err)
		}
	}()

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr(),
		DialTimeout:  cfg.Redis.Timeout,
		ReadTimeout:  cfg.Redis.Timeout,
		WriteTimeout: cfg.Redis.Timeout,
	})
	defer func() {
		_ = rdb.Close()
	}()

	limiter := ratelimit.NewRedisLimiter(
		rdb,
		cfg.RateLimit.ReplenishRate,
		cfg.RateLimit.BurstCapacity,
		cfg.RateLimit.RequestedTokens,
		logger,
	)

	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: cfg.EurekaURL,
		AppName:   "API-GATEWAY",
		Port:      cfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(ctx)
	defer func() {
		eureka.Stop(context.Background())
	}()

	gw, err := server.NewGateway(cfgMgr, tel, eureka, limiter, redisPinger{client: rdb}, logger)
	if err != nil {
		logger.Error("failed to initialize gateway", "err", err)
		os.Exit(1)
	}

	trafficSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.ServerPort),
		Handler:           gw.TrafficHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	mgmtSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.ManagementPort),
		Handler:           gw.ManagementHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("traffic server listening", "addr", trafficSrv.Addr)
		if err := trafficSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("traffic server: %w", err)
		}
	}()
	go func() {
		logger.Info("management server listening", "addr", mgmtSrv.Addr)
		if err := mgmtSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("management server: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("server exited unexpectedly", "err", err)
		stop()
	}

	sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = trafficSrv.Shutdown(sdCtx)
	_ = mgmtSrv.Shutdown(sdCtx)
	logger.Info("api-gateway stopped cleanly")
}
