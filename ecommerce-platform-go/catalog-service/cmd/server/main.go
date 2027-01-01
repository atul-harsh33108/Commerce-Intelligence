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

	"github.com/ecommerce/catalog-service/internal/cache"
	"github.com/ecommerce/catalog-service/internal/config"
	"github.com/ecommerce/catalog-service/internal/discovery"
	"github.com/ecommerce/catalog-service/internal/handler"
	"github.com/ecommerce/catalog-service/internal/migrate"
	"github.com/ecommerce/catalog-service/internal/outbox"
	"github.com/ecommerce/catalog-service/internal/repository"
	"github.com/ecommerce/catalog-service/internal/security"
	"github.com/ecommerce/catalog-service/internal/service"
	"github.com/ecommerce/catalog-service/internal/telemetry"
	"github.com/ecommerce/catalog-service/migrations"
	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Fetch configuration from config-server (with retry & fail-fast).
	loader := config.NewConfigServerLoader(logger)
	cfg, err := loader.Load(ctx)
	if err != nil {
		logger.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}
	cfgMgr, err := config.NewManager(cfg, loader)
	if err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	// 2. Telemetry (Prometheus + OTel Zipkin).
	tel := telemetry.New(cfg.AppName, cfg.ZipkinEndpoint, logger)
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(shCtx); err != nil {
			logger.Warn("telemetry shutdown failed", "err", err)
		}
	}()

	// 3. Database connection (pgx via GORM; AutoMigrate is NEVER used).
	dsn, err := cfg.DB.DSN()
	if err != nil {
		logger.Error("invalid database DSN", "err", err)
		os.Exit(1)
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		logger.Error("failed to connect to postgres", "err", err)
		os.Exit(1)
	}
	sqlDB, err := db.DB()
	if err != nil {
		logger.Error("failed to obtain underlying sql.DB", "err", err)
		os.Exit(1)
	}
	sqlDB.SetMaxOpenConns(cfg.DB.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.DB.MaxOpenConns)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)
	defer sqlDB.Close()

	// 4. Embedded SQL migrations (Flyway-compatible).
	migCtx, migCancel := context.WithTimeout(ctx, 30*time.Second)
	if err := migrate.Run(migCtx, sqlDB, migrations.Files, logger); err != nil {
		migCancel()
		logger.Error("database migration failed", "err", err)
		os.Exit(1)
	}
	migCancel()

	// 5. Prometheus DB & outbox gauges.
	tel.RegisterGaugeFunc("db_pool_connections_in_use", "Number of database pool connections currently in use.", func() float64 {
		return float64(sqlDB.Stats().InUse)
	})
	tel.RegisterGaugeFunc("outbox_pending", "Outbox events written but not yet published to Kafka.", func() float64 {
		qCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		n, err := outbox.PendingCount(qCtx, db)
		if err != nil {
			logger.Warn("failed to scrape outbox_pending", "err", err)
			return 0
		}
		return float64(n)
	})

	// 6. Redis cache-aside client.
	redisClient := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr(),
		DialTimeout:  cfg.Redis.Timeout,
		ReadTimeout:  cfg.Redis.Timeout,
		WriteTimeout: cfg.Redis.Timeout,
	})
	defer redisClient.Close()
	productCache := cache.NewRedisCache(redisClient, cfg.Catalog.CacheTTL, cfg.Catalog.CategoriesTTL, tel, logger)

	// 7. Kafka topic provisioning & outbox relay.
	topicCtx, topicCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := outbox.EnsureTopic(topicCtx, cfg.Kafka.BootstrapServers, cfg.Kafka.ProductUpdatedTopic, 3, 1, logger); err != nil {
		logger.Warn("kafka topic provisioning failed on startup; will retry when relay publishes",
			"topic", cfg.Kafka.ProductUpdatedTopic, "err", err)
	}
	topicCancel()

	kafkaWriter := outbox.NewKafkaWriter(cfg.Kafka.BootstrapServers)
	defer func() {
		if err := kafkaWriter.Close(); err != nil {
			logger.Warn("kafka writer close failed", "err", err)
		}
	}()

	writer := outbox.NewOutboxWriter(logger)
	publisher := outbox.NewOutboxPublisher(db, kafkaWriter, tel.Tracer, cfg.Outbox.BatchSize, logger)
	relay := outbox.NewOutboxRelay(db, publisher, cfg.Outbox.PollInterval, func() bool {
		return cfgMgr.Get().Outbox.Enabled
	}, logger)
	relay.Start(ctx)
	defer relay.Stop()

	// 8. JWT verifier (atomic for /actuator/refresh).
	initialVerifier, err := security.NewJWTVerifier(cfg.JWT.Secret, cfg.JWT.Issuer)
	if err != nil {
		logger.Error("failed to initialize JWT verifier", "err", err)
		os.Exit(1)
	}
	var verifierPtr atomic.Pointer[security.JWTVerifier]
	verifierPtr.Store(initialVerifier)

	// 9. Repository, Service, Handlers, Router.
	repo := repository.NewProductRepository(db)
	svc := service.NewProductService(repo, productCache, writer, func() string {
		return cfgMgr.Get().Kafka.ProductUpdatedTopic
	}, logger)

	productHandler := handler.NewProductHandler(svc, logger)
	actuatorHandler := handler.NewActuatorHandler(
		cfgMgr,
		func(hCtx context.Context) error { return sqlDB.PingContext(hCtx) },
		func(hCtx context.Context) error { return productCache.Ping(hCtx) },
		tel.Registry,
		func(next *config.Config) {
			if v, err := security.NewJWTVerifier(next.JWT.Secret, next.JWT.Issuer); err == nil {
				verifierPtr.Store(v)
			}
		},
	)

	router := handler.NewRouter(handler.RouterOptions{
		ProductHandler:  productHandler,
		ActuatorHandler: actuatorHandler,
		VerifierFn:      verifierPtr.Load,
		Telemetry:       tel,
		Logger:          logger,
	})

	// 10. Eureka discovery registration (non-fatal if offline).
	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: cfg.EurekaURL,
		AppName:   "CATALOG-SERVICE",
		Port:      cfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(ctx)
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eureka.Stop(shCtx)
	}()

	// 11. HTTP Server with graceful shutdown.
	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.ServerPort),
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("catalog-service listening", "port", cfg.ServerPort, "profile", cfg.Profile)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down catalog-service")
	case err := <-errCh:
		logger.Error("http server failed", "err", err)
		os.Exit(1)
	}

	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shCtx); err != nil {
		logger.Warn("graceful http shutdown error", "err", err)
	}
}
