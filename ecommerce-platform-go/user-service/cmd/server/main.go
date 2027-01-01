package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/ecommerce/user-service/internal/actuator"
	"github.com/ecommerce/user-service/internal/config"
	"github.com/ecommerce/user-service/internal/discovery"
	"github.com/ecommerce/user-service/internal/handler"
	"github.com/ecommerce/user-service/internal/migrate"
	"github.com/ecommerce/user-service/internal/repo"
	"github.com/ecommerce/user-service/internal/security"
	"github.com/ecommerce/user-service/internal/service"
	"github.com/ecommerce/user-service/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	loader := config.NewConfigServerLoader(logger)
	initialCfg, err := loader.Load(ctx)
	if err != nil {
		logger.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}

	cfgMgr, err := config.NewManager(initialCfg, loader)
	if err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	initialJWT, err := security.NewJWTManager(
		initialCfg.JWT.Secret,
		initialCfg.JWT.Issuer,
		initialCfg.JWT.ExpirationMinutes,
	)
	if err != nil {
		logger.Error("failed to initialize JWT manager", "err", err)
		os.Exit(1)
	}
	var jwtPtr atomic.Pointer[security.JWTManager]
	jwtPtr.Store(initialJWT)

	dsn, err := initialCfg.NormalizedDSN()
	if err != nil {
		logger.Error("invalid database DSN", "err", err)
		os.Exit(1)
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Warn),
	})
	if err != nil {
		logger.Error("failed to connect to database", "err", err)
		os.Exit(1)
	}

	sqlDB, err := db.DB()
	if err != nil {
		logger.Error("failed to access underlying sql.DB", "err", err)
		os.Exit(1)
	}
	sqlDB.SetMaxOpenConns(initialCfg.DB.MaxPoolSize)
	sqlDB.SetMaxIdleConns(min(5, initialCfg.DB.MaxPoolSize))
	sqlDB.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, pingCancel := context.WithTimeout(ctx, 10*time.Second)
	err = sqlDB.PingContext(pingCtx)
	pingCancel()
	if err != nil {
		logger.Error("database ping failed", "err", err)
		_ = sqlDB.Close()
		os.Exit(1)
	}

	migCtx, migCancel := context.WithTimeout(ctx, 30*time.Second)
	err = migrate.Run(migCtx, sqlDB, logger)
	migCancel()
	if err != nil {
		logger.Error("database migrations failed", "err", err)
		_ = sqlDB.Close()
		os.Exit(1)
	}

	tel := telemetry.New(config.AppName, initialCfg.ZipkinEndpoint, sqlDB, logger)

	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: initialCfg.EurekaURL,
		AppName:   "USER-SERVICE",
		Port:      initialCfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(ctx)

	onRefresh := func(rCtx context.Context) (*config.Config, error) {
		next, rErr := cfgMgr.Refresh(rCtx)
		if rErr != nil {
			return nil, rErr
		}
		nextJWT, jErr := security.NewJWTManager(next.JWT.Secret, next.JWT.Issuer, next.JWT.ExpirationMinutes)
		if jErr != nil {
			return nil, jErr
		}
		jwtPtr.Store(nextJWT)
		logger.Info("configuration refreshed", "profile", next.Profile, "jwtAlg", nextJWT.Algorithm())
		return next, nil
	}

	userRepo := repo.NewGormUserRepository(db)
	userSvc := service.NewUserService(userRepo, jwtPtr.Load, logger)
	actHandler := actuator.NewHandler(cfgMgr, tel.Registry, sqlDB, onRefresh)

	gin.SetMode(gin.ReleaseMode)
	router := handler.NewRouter(handler.Dependencies{
		UserService: userSvc,
		JWTProvider: jwtPtr.Load,
		Actuator:    actHandler,
		Telemetry:   tel,
		Logger:      logger,
	})

	addr := fmt.Sprintf(":%d", initialCfg.ServerPort)
	srv := &http.Server{
		Addr:              addr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("user-service listening",
			"addr", addr,
			"profile", initialCfg.Profile,
			"jwtAlg", initialJWT.Algorithm(),
			"maxPool", initialCfg.DB.MaxPoolSize,
		)
		if sErr := srv.ListenAndServe(); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			errCh <- sErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down user-service")
	case sErr := <-errCh:
		if sErr != nil {
			logger.Error("http server error", "err", sErr)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	eureka.Stop(shutdownCtx)
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http server shutdown error", "err", err)
	}
	if err := sqlDB.Close(); err != nil {
		logger.Warn("database close error", "err", err)
	}
	if err := tel.Shutdown(shutdownCtx); err != nil {
		logger.Warn("telemetry shutdown error", "err", err)
	}
	logger.Info("user-service stopped")
}
