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

	"github.com/ecommerce/inventory-service/internal/config"
	"github.com/ecommerce/inventory-service/internal/discovery"
	"github.com/ecommerce/inventory-service/internal/handler"
	"github.com/ecommerce/inventory-service/internal/migrate"
	"github.com/ecommerce/inventory-service/internal/outbox"
	"github.com/ecommerce/inventory-service/internal/repo"
	"github.com/ecommerce/inventory-service/internal/saga"
	"github.com/ecommerce/inventory-service/internal/security"
	"github.com/ecommerce/inventory-service/internal/service"
	"github.com/ecommerce/inventory-service/internal/telemetry"
	"github.com/ecommerce/inventory-service/migrations"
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

	// 6. Kafka topic provisioning (owned topics, owned DLTs, and consumed topics).
	topicsToEnsure := []string{
		cfg.Kafka.InventoryReservedTopic,
		cfg.Kafka.InventoryFailedTopic,
		cfg.Kafka.OrderPlacedTopic,
		cfg.Kafka.PaymentCompletedTopic,
		cfg.Kafka.OrderCancelledTopic,
		saga.DLTTopicName(cfg.Kafka.OrderPlacedTopic, cfg.Kafka.GroupID),
		saga.DLTTopicName(cfg.Kafka.PaymentCompletedTopic, cfg.Kafka.GroupID),
		saga.DLTTopicName(cfg.Kafka.OrderCancelledTopic, cfg.Kafka.GroupID),
	}
	topicCtx, topicCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := outbox.EnsureTopics(topicCtx, cfg.Kafka.BootstrapServers, topicsToEnsure, 3, 1, logger); err != nil {
		logger.Warn("kafka topic provisioning failed on startup; will retry later", "err", err)
	}
	topicCancel()

	// 7. Outbox writer, publisher, and relay.
	kafkaWriter := outbox.NewKafkaWriter(cfg.Kafka.BootstrapServers)
	defer func() {
		if err := kafkaWriter.Close(); err != nil {
			logger.Warn("kafka writer close failed", "err", err)
		}
	}()

	outboxWriter := outbox.NewOutboxWriter(logger)
	publisher := outbox.NewOutboxPublisher(db, kafkaWriter, tel.Tracer, cfg.Outbox.BatchSize, logger)
	relay := outbox.NewOutboxRelay(db, publisher, cfg.Outbox.PollInterval, func() bool {
		return cfgMgr.Get().Outbox.Enabled
	}, logger)
	relay.Start(ctx)
	defer relay.Stop()

	// 8. Repository, Service, and Saga Consumer.
	invRepo := repo.NewInventoryRepo(db)
	invSvc := service.NewInventoryService(invRepo, logger)

	listener := saga.NewListener(saga.Options{
		Brokers: cfg.Kafka.BootstrapServers,
		GroupID: cfg.Kafka.GroupID,
		Topics: saga.TopicsConfig{
			OrderPlaced:       cfg.Kafka.OrderPlacedTopic,
			InventoryReserved: cfg.Kafka.InventoryReservedTopic,
			InventoryFailed:   cfg.Kafka.InventoryFailedTopic,
			PaymentCompleted:  cfg.Kafka.PaymentCompletedTopic,
			OrderCancelled:    cfg.Kafka.OrderCancelledTopic,
		},
		Service:      invSvc,
		OutboxWriter: outboxWriter,
		Tracer:       tel.Tracer,
		LagGauge:     tel.KafkaLag,
		Logger:       logger,
	})
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		listener.Run(ctx)
	}()

	// 9. JWT verifier (atomic for /actuator/refresh).
	initialVerifier, err := security.NewJWTVerifier(cfg.JWT.Secret, cfg.JWT.Issuer)
	if err != nil {
		logger.Error("failed to initialize JWT verifier", "err", err)
		os.Exit(1)
	}
	var verifierPtr atomic.Pointer[security.JWTVerifier]
	verifierPtr.Store(initialVerifier)

	// 10. HTTP Handlers & Router.
	invHandler := handler.NewInventoryHandler(invSvc, logger)
	actuatorHandler := handler.NewActuatorHandler(
		cfgMgr,
		func(hCtx context.Context) error { return sqlDB.PingContext(hCtx) },
		tel.Registry,
		func(next *config.Config) {
			if v, err := security.NewJWTVerifier(next.JWT.Secret, next.JWT.Issuer); err == nil {
				verifierPtr.Store(v)
			}
		},
	)

	router := handler.NewRouter(handler.RouterOptions{
		InventoryHandler: invHandler,
		ActuatorHandler:  actuatorHandler,
		VerifierFn:       verifierPtr.Load,
		Telemetry:        tel,
		Logger:           logger,
	})

	// 11. Eureka discovery registration (non-fatal if offline).
	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: cfg.EurekaURL,
		AppName:   "INVENTORY-SERVICE",
		Port:      cfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(ctx)
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eureka.Stop(shCtx)
	}()

	// 12. HTTP Server with graceful shutdown.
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
		logger.Info("inventory-service listening", "port", cfg.ServerPort, "profile", cfg.Profile)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down inventory-service")
	case err := <-errCh:
		logger.Error("http server failed", "err", err)
		os.Exit(1)
	}

	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shCtx); err != nil {
		logger.Warn("graceful http shutdown error", "err", err)
	}

	select {
	case <-consumerDone:
	case <-time.After(5 * time.Second):
		logger.Warn("timed out waiting for kafka consumer shutdown")
	}
}
