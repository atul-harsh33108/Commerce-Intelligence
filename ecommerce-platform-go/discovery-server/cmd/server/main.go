package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ecommerce/discovery-server/internal/actuator"
	"github.com/ecommerce/discovery-server/internal/config"
	"github.com/ecommerce/discovery-server/internal/httpapi"
	"github.com/ecommerce/discovery-server/internal/registry"
	"github.com/ecommerce/discovery-server/internal/telemetry"
	"github.com/gin-gonic/gin"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg := config.Load()

	shutdownTracer := telemetry.InitTracer(context.Background(), config.ServiceName, cfg.ZipkinEndpoint, logger)

	gin.SetMode(gin.ReleaseMode)
	reg := registry.New(cfg.DefaultLeaseDuration, cfg.EvictionInterval, logger)
	reg.Start()

	metrics := actuator.NewMetrics(config.ServiceName, reg)
	srvHandler := httpapi.NewServer(cfg, reg, metrics)

	httpServer := &http.Server{
		Addr:              ":" + cfg.ServerPort,
		Handler:           srvHandler.Router(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("discovery-server listening",
			"addr", httpServer.Addr,
			"hostname", cfg.Hostname,
			"evictionInterval", cfg.EvictionInterval.String(),
			"defaultLease", cfg.DefaultLeaseDuration.String(),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server failed", "error", err)
			reg.Stop()
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	reg.Stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}
	if err := shutdownTracer(shutdownCtx); err != nil {
		logger.Warn("tracer shutdown error", "error", err)
	}
	logger.Info("discovery-server stopped")
}
