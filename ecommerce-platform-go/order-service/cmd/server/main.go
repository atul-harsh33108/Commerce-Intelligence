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

	"github.com/ecommerce/order-service/internal/app"
	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/discovery"
	"github.com/ecommerce/order-service/internal/migrate"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/saga"
	"github.com/ecommerce/order-service/internal/security"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/ecommerce/order-service/internal/telemetry"
	"github.com/ecommerce/order-service/migrations"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

func main() {
	decimal.MarshalJSONWithoutQuotes = true
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Load configuration from config-server (with retry, fail-fast).
	loader := config.NewConfigServerLoader(logger)
	cfg, err := loader.Load(rootCtx)
	if err != nil {
		logger.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}
	cfgMgr, err := config.NewManager(cfg, loader)
	if err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	// 2. Initialize OpenTelemetry Zipkin exporter.
	tp, shutdownTracer, err := telemetry.InitTracer(rootCtx, cfg.ZipkinEndpoint, logger)
	if err != nil {
		logger.Error("failed to init tracer", "err", err)
		os.Exit(1)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracer(ctx)
	}()
	tracer := tp.Tracer(telemetry.ServiceName)

	// 3. Connect to PostgreSQL and run embedded SQL migrations (NEVER GORM AutoMigrate).
	dsn, err := cfg.DB.DSN()
	if err != nil {
		logger.Error("invalid db dsn", "err", err)
		os.Exit(1)
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Warn),
	})
	if err != nil {
		logger.Error("failed to connect to postgres", "err", err)
		os.Exit(1)
	}
	sqlDB, err := db.DB()
	if err != nil {
		logger.Error("failed to get underlying sql.DB", "err", err)
		os.Exit(1)
	}
	sqlDB.SetMaxOpenConns(cfg.DB.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.DB.MaxOpenConns / 2)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)
	defer sqlDB.Close()

	if err := migrate.Run(rootCtx, sqlDB, migrations.Files, logger); err != nil {
		logger.Error("failed to run migrations", "err", err)
		os.Exit(1)
	}

	// 4. JWT verifier (atomic for /actuator/refresh).
	verifier, err := security.NewJWTVerifier(cfg.JWT.Secret, cfg.JWT.Issuer)
	if err != nil {
		logger.Error("failed to init JWT verifier", "err", err)
		os.Exit(1)
	}
	var verifierPtr atomic.Pointer[security.JWTVerifier]
	verifierPtr.Store(verifier)

	// 5. Metrics + Eureka discovery.
	metrics := telemetry.NewMetrics()
	eureka := discovery.NewClient(discovery.Options{
		EurekaURL: cfg.EurekaURL,
		AppName:   "ORDER-SERVICE",
		Port:      cfg.ServerPort,
		Logger:    logger,
	})
	eureka.Start(rootCtx)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eureka.Stop(ctx)
	}()

	// 6. Resilient downstream HTTP clients.
	catClient := client.NewCatalogClient(client.ClientOptions{
		Resolver:      eureka,
		OnStateChange: metrics.SetCircuitBreakerState,
		Logger:        logger,
	})
	invClient := client.NewInventoryClient(client.InventoryClientOptions{
		ClientOptions: client.ClientOptions{
			Resolver:      eureka,
			OnStateChange: metrics.SetCircuitBreakerState,
			Logger:        logger,
		},
	})

	// 7. Ensure Kafka topics & DLTs exist (KAFKA_AUTO_CREATE_TOPICS_ENABLE=false).
	ensureCtx, ensureCancel := context.WithTimeout(rootCtx, 15*time.Second)
	for _, topic := range append(cfg.Kafka.Topics.OwnedTopics(), cfg.Kafka.Topics.OwnedDLTs(cfg.Kafka.ConsumerGroup)...) {
		if err := outbox.EnsureTopic(ensureCtx, cfg.Kafka.BootstrapServers, topic, 3, 1, logger); err != nil {
			logger.Warn("failed to ensure kafka topic", "topic", topic, "err", err)
		}
	}
	ensureCancel()

	// 8. Outbox writer, publisher, and relay.
	kafkaWriter := outbox.NewKafkaWriter(cfg.Kafka.BootstrapServers)
	defer func() { _ = kafkaWriter.Close() }()

	writer := outbox.NewOutboxWriter(logger)
	publisher := outbox.NewOutboxPublisher(db, kafkaWriter, tracer, cfg.Outbox.BatchSize, logger)
	relay := outbox.NewOutboxRelay(db, publisher, cfg.Outbox.PollInterval, func() bool {
		return cfgMgr.Get().Outbox.Enabled
	}, logger)
	relay.Start(rootCtx)
	defer relay.Stop()

	// 9. OrderService, OrderSaga, Kafka ConsumerGroup, and OrderRecoveryJob.
	topicsCfg := service.TopicsConfig{
		OrderPlaced:    cfg.Kafka.Topics.OrderPlaced,
		OrderConfirmed: cfg.Kafka.Topics.OrderConfirmed,
		OrderCancelled: cfg.Kafka.Topics.OrderCancelled,
	}
	orderSvc := service.NewOrderService(db, catClient, invClient, writer, topicsCfg, logger)
	orderSaga := saga.NewOrderSaga(db, writer, topicsCfg, logger)

	consumer := saga.NewConsumerGroup(saga.ConsumerOptions{
		Brokers: cfg.Kafka.BootstrapServers,
		GroupID: cfg.Kafka.ConsumerGroup,
		Topics:  cfg.Kafka.Topics,
		Saga:    orderSaga,
		Tracer:  tracer,
		LagFn:   metrics.SetKafkaLag,
		Logger:  logger,
	})
	consumer.Start(rootCtx)
	defer consumer.Stop()

	recovery := saga.NewOrderRecoveryJob(
		db,
		orderSaga,
		cfg.Saga.Timeout,
		cfg.Saga.RecoveryInterval,
		func() bool { return cfgMgr.Get().Saga.RecoveryEnabled },
		logger,
	)
	recovery.Start(rootCtx)
	defer recovery.Stop()

	// 10. HTTP server.
	if cfg.Profile == "prod" {
		gin.SetMode(gin.ReleaseMode)
	}
	router := app.NewRouter(app.RouterDeps{
		DB:          db,
		CfgMgr:      cfgMgr,
		OrderSvc:    orderSvc,
		VerifierFn:  verifierPtr.Load,
		Metrics:     metrics,
		Tracer:      tracer,
		CatalogCB:   catClient.Breaker(),
		InventoryCB: invClient.Breaker(),
		OnRefresh: func(next *config.Config) {
			if nv, err := security.NewJWTVerifier(next.JWT.Secret, next.JWT.Issuer); err == nil {
				verifierPtr.Store(nv)
			}
		},
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.ServerPort),
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("order-service listening", "port", cfg.ServerPort, "profile", cfg.Profile)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-rootCtx.Done()
	logger.Info("shutting down order-service")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}
