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

	"github.com/ecommerce/payment-service/internal/config"
	"github.com/ecommerce/payment-service/internal/discovery"
	"github.com/ecommerce/payment-service/internal/handler"
	"github.com/ecommerce/payment-service/internal/migrate"
	"github.com/ecommerce/payment-service/internal/outbox"
	"github.com/ecommerce/payment-service/internal/saga"
	"github.com/ecommerce/payment-service/internal/security"
	"github.com/ecommerce/payment-service/internal/service"
	"github.com/ecommerce/payment-service/internal/telemetry"
	"github.com/ecommerce/payment-service/migrations"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type dynamicPaymentConfig struct {
	mgr *config.Manager
}

func (d dynamicPaymentConfig) FailureRate() float64 {
	return d.mgr.Get().Payment.FailureRate
}

func (d dynamicPaymentConfig) Latency() time.Duration {
	return d.mgr.Get().Payment.Latency
}

func main() {
	// Ensure numeric JSON serialization for decimals (e.g., 59.90, never "59.90").
	decimal.MarshalJSONWithoutQuotes = true

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Load config from config-server (6-attempt fail-fast retry).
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
	cfg := cfgMgr.Get()
	logger.Info("configuration loaded",
		"profile", cfg.Profile,
		"port", cfg.ServerPort,
		"failureRate", cfg.Payment.FailureRate,
		"latency", cfg.Payment.Latency.String(),
		"outboxEnabled", cfg.Outbox.Enabled,
	)

	// 2. Initialize telemetry (Prometheus + OTel/Zipkin).
	tel := telemetry.New(cfg.AppName, cfg.ZipkinEndpoint, logger)
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tel.Shutdown(shCtx)
	}()

	// 3. Connect to PostgreSQL and apply embedded SQL migrations (never AutoMigrate).
	dsn, err := cfg.DB.DSN()
	if err != nil {
		logger.Error("invalid database DSN", "err", err)
		os.Exit(1)
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		logger.Error("failed to open postgres connection", "err", err)
		os.Exit(1)
	}
	sqlDB, err := db.DB()
	if err != nil {
		logger.Error("failed to unwrap sql.DB", "err", err)
		os.Exit(1)
	}
	defer sqlDB.Close()
	sqlDB.SetMaxOpenConns(cfg.DB.MaxOpenConns)
	sqlDB.SetMaxIdleConns(max(2, cfg.DB.MaxOpenConns/2))
	sqlDB.SetConnMaxLifetime(15 * time.Minute)

	migCtx, migCancel := context.WithTimeout(ctx, 30*time.Second)
	if err := migrate.Run(migCtx, sqlDB, migrations.Files, logger); err != nil {
		migCancel()
		logger.Error("database migration failed", "err", err)
		os.Exit(1)
	}
	migCancel()

	// Register Prometheus gauges.
	tel.RegisterGaugeFunc("db_pool_connections_in_use", "Number of database connections currently in use.", func() float64 {
		return float64(sqlDB.Stats().InUse)
	})
	tel.RegisterGaugeFunc("outbox_pending", "Number of unpublished rows in outbox_events.", func() float64 {
		qCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		n, err := outbox.PendingCount(qCtx, db)
		if err != nil {
			return -1
		}
		return float64(n)
	})

	// 4. Initialize JWT verifier (atomic pointer for /actuator/refresh).
	verifier, err := security.NewJWTVerifier(cfg.JWT.Secret, cfg.JWT.Issuer)
	if err != nil {
		logger.Error("failed to initialize JWT verifier", "err", err)
		os.Exit(1)
	}
	var verifierPtr atomic.Pointer[security.JWTVerifier]
	verifierPtr.Store(verifier)

	// 5. Ensure owned Kafka topics and DLT exist (broker has auto-create disabled).
	dltTopic := saga.DLTTopicName(cfg.Kafka.InventoryReservedTopic, cfg.Kafka.ConsumerGroup)
	topicCtx, topicCancel := context.WithTimeout(ctx, 15*time.Second)
	if err := outbox.EnsureTopics(topicCtx, cfg.Kafka.BootstrapServers, 3, 1, logger,
		cfg.Kafka.PaymentCompletedTopic,
		cfg.Kafka.PaymentFailedTopic,
		dltTopic,
	); err != nil {
		logger.Warn("failed to ensure kafka topics on startup; broker may be unreachable", "err", err)
	}
	topicCancel()

	// 6. Initialize outbox writer, publisher, and relay.
	outboxWriter := outbox.NewOutboxWriter(logger)
	kafkaWriter := outbox.NewKafkaWriter(cfg.Kafka.BootstrapServers)
	defer func() {
		_ = kafkaWriter.Close()
	}()
	publisher := outbox.NewOutboxPublisher(db, kafkaWriter, tel.Tracer, cfg.Outbox.BatchSize, logger)
	relay := outbox.NewOutboxRelay(db, publisher, cfg.Outbox.PollInterval, func() bool {
		return cfgMgr.Get().Outbox.Enabled
	}, logger)
	relay.Start(ctx)
	defer relay.Stop()

	// 7. Initialize payment service & Kafka saga listener.
	paymentSvc := service.NewPaymentService(
		db,
		cfg.Payment.FailureRate,
		cfg.Payment.Latency,
		service.WithConfigProvider(dynamicPaymentConfig{mgr: cfgMgr}),
		service.WithLogger(logger),
	)

	sagaListener := saga.NewPaymentSagaListener(saga.Options{
		Brokers:                cfg.Kafka.BootstrapServers,
		GroupID:                cfg.Kafka.ConsumerGroup,
		InventoryReservedTopic: cfg.Kafka.InventoryReservedTopic,
		PaymentCompletedTopic:  cfg.Kafka.PaymentCompletedTopic,
		PaymentFailedTopic:     cfg.Kafka.PaymentFailedTopic,
		DB:                     db,
		PaymentService:         paymentSvc,
		OutboxWriter:           outboxWriter,
		Tracer:                 tel.Tracer,
		LagGauge:               tel.KafkaLag,
		Logger:                 logger,
	})
	sagaDone := make(chan struct{})
	go func() {
		defer close(sagaDone)
		_ = sagaListener.Run(ctx)
	}()

	// 8. Register with Eureka (non-fatal if offline).
	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: cfg.EurekaURL,
		AppName:   "PAYMENT-SERVICE",
		Port:      cfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(ctx)
	defer func() {
		dCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eureka.Stop(dCtx)
	}()

	// 9. HTTP router and server with graceful shutdown.
	refreshFn := func(rCtx context.Context) (*config.Config, error) {
		next, err := cfgMgr.Refresh(rCtx)
		if err != nil {
			return nil, err
		}
		nextVerifier, vErr := security.NewJWTVerifier(next.JWT.Secret, next.JWT.Issuer)
		if vErr == nil {
			verifierPtr.Store(nextVerifier)
		}
		return next, nil
	}

	gin.SetMode(gin.ReleaseMode)
	router := handler.NewRouter(
		handler.NewPaymentHandler(paymentSvc),
		handler.NewActuatorHandler(cfgMgr, sqlDB, tel.Registry, refreshFn),
		func() *security.JWTVerifier { return verifierPtr.Load() },
		tel,
	)

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.ServerPort),
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("payment-service listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("http server error", "err", err)
		stop()
	}

	shCtx, shCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shCancel()
	if err := srv.Shutdown(shCtx); err != nil {
		logger.Warn("http server shutdown error", "err", err)
	}
	<-sagaDone
	logger.Info("payment-service stopped cleanly")
}
