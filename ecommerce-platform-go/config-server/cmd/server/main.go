package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ecommerce/config-server/internal/actuator"
	"github.com/ecommerce/config-server/internal/configstore"
	"github.com/ecommerce/config-server/internal/server"
	"github.com/ecommerce/config-server/internal/telemetry"
)

const (
	defaultPort            = "8888"
	defaultActiveProfiles  = "native"
	shutdownTimeout        = 10 * time.Second
	tracerFlushTimeout     = 5 * time.Second
	readHeaderTimeout      = 5 * time.Second
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port, err := resolvePort(os.Getenv("SERVER_PORT"))
	if err != nil {
		logger.Error("invalid SERVER_PORT", "error", err)
		os.Exit(1)
	}

	activeProfiles := strings.TrimSpace(os.Getenv("SPRING_PROFILES_ACTIVE"))
	if activeProfiles == "" {
		activeProfiles = defaultActiveProfiles
	}

	store := configstore.New(os.Getenv("CONFIG_REPO"))
	if st := store.Status(); st.Err != nil {
		logger.Warn("config-repo directory not readable at startup; readiness will report DOWN",
			"path", st.Path, "error", st.Err)
	} else {
		logger.Info("config-repo ready", "path", st.Path, "files", len(st.Files))
	}

	shutdownTracer := telemetry.InitTracer(context.Background(), logger)
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), tracerFlushTimeout)
		defer cancel()
		if err := shutdownTracer(flushCtx); err != nil {
			logger.Warn("error shutting down tracer provider", "error", err)
		}
	}()

	gin.SetMode(gin.ReleaseMode)
	metrics := actuator.NewMetrics()
	env := actuator.EnvSummary{
		ConfigRepo:     store.RepoDir(),
		ServerPort:     port,
		ActiveProfiles: activeProfiles,
	}
	router := server.NewRouter(store, env, metrics)

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           router,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("config-server listening", "port", port, "configRepo", store.RepoDir(), "activeProfiles", activeProfiles)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server failed", "error", err)
			os.Exit(1)
		}
	case <-sigCtx.Done():
		logger.Info("shutdown signal received")
	}

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}
	logger.Info("config-server stopped cleanly")
}

func resolvePort(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return defaultPort, nil
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("port %q must be an integer between 1 and 65535", p)
	}
	return strconv.Itoa(n), nil
}
