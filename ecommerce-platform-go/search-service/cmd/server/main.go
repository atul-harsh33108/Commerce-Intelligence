package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ecommerce/search-service/internal/config"
	"github.com/ecommerce/search-service/internal/consumer"
	"github.com/ecommerce/search-service/internal/discovery"
	"github.com/ecommerce/search-service/internal/es"
	"github.com/ecommerce/search-service/internal/handler"
	"github.com/ecommerce/search-service/internal/search"
	"github.com/ecommerce/search-service/internal/security"
	"github.com/ecommerce/search-service/internal/telemetry"
	"github.com/shopspring/decimal"
)

func main() {
	// Ensure prices in SearchHit and documents always serialize as JSON numbers (never quoted strings).
	decimal.MarshalJSONWithoutQuotes = true

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	loader := config.NewConfigServerLoader(logger)
	initialCfg, err := loader.Load(ctx)
	if err != nil {
		logger.Error("failed to load initial configuration", "err", err)
		os.Exit(1)
	}

	cfgManager, err := config.NewManager(initialCfg, loader)
	if err != nil {
		logger.Error("invalid initial configuration", "err", err)
		os.Exit(1)
	}

	cfg := cfgManager.Get()
	logger.Info("configuration loaded",
		"profile", cfg.Profile,
		"port", cfg.ServerPort,
		"esUris", cfg.Elasticsearch.URIs,
		"kafkaBrokers", cfg.Kafka.BootstrapServers,
		"topic", cfg.Kafka.ProductUpdated,
		"group", cfg.Kafka.ConsumerGroup,
		"index", cfg.Search.IndexName,
		"recreateIndex", cfg.Search.RecreateIndexOnStart,
	)

	tel := telemetry.New(cfg.AppName, cfg.ZipkinEndpoint, logger)
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tel.Shutdown(shCtx)
	}()

	esClient, err := es.NewClient(cfg.Elasticsearch.URIs, cfg.Elasticsearch.ConnTimeout, cfg.Elasticsearch.SocketTimeout)
	if err != nil {
		logger.Error("failed to create elasticsearch client", "err", err)
		os.Exit(1)
	}

	// Ensure index exists with product_analyzer and explicit mapping at startup (non-fatal retry warning if ES down).
	initCtx, initCancel := context.WithTimeout(ctx, 10*time.Second)
	initializer := es.NewIndexInitializer(esClient, logger)
	if err := initializer.EnsureIndex(initCtx, cfg.Search.IndexName, cfg.Search.RecreateIndexOnStart); err != nil {
		logger.Error("failed to initialize elasticsearch index at startup", "index", cfg.Search.IndexName, "err", err)
	}
	initCancel()

	// Ensure Kafka source topic and DLT exist on startup (3 partitions, RF 1).
	dltTopic := consumer.DLTTopicName(cfg.Kafka.ProductUpdated, cfg.Kafka.ConsumerGroup)
	topicCtx, topicCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := consumer.EnsureTopics(topicCtx, cfg.Kafka.BootstrapServers, cfg.Kafka.ProductUpdated, dltTopic); err != nil {
		logger.Warn("failed to ensure kafka topics at startup", "topics", []string{cfg.Kafka.ProductUpdated, dltTopic}, "err", err)
	}
	topicCancel()

	// JWT verifier provider (rebuilds automatically if secret/issuer changes on /actuator/refresh).
	verifierMu := sync.RWMutex{}
	var cachedSecret, cachedIssuer string
	var cachedVerifier *security.JWTVerifier
	verifierProvider := func() *security.JWTVerifier {
		cur := cfgManager.Get()
		verifierMu.RLock()
		if cachedVerifier != nil && cur.JWT.Secret == cachedSecret && cur.JWT.Issuer == cachedIssuer {
			v := cachedVerifier
			verifierMu.RUnlock()
			return v
		}
		verifierMu.RUnlock()

		verifierMu.Lock()
		defer verifierMu.Unlock()
		v, err := security.NewJWTVerifier(cur.JWT.Secret, cur.JWT.Issuer)
		if err != nil {
			logger.Error("failed to build JWT verifier", "err", err)
			return cachedVerifier
		}
		cachedSecret = cur.JWT.Secret
		cachedIssuer = cur.JWT.Issuer
		cachedVerifier = v
		return v
	}
	_ = verifierProvider()

	indexer := es.NewProductIndexer(esClient, logger)
	searchSvc := search.NewService(esClient, cfg.Search.IndexName, cfg.Search.FacetSize)

	kafkaConsumer := consumer.New(consumer.Options{
		Brokers:   cfg.Kafka.BootstrapServers,
		Topic:     cfg.Kafka.ProductUpdated,
		GroupID:   cfg.Kafka.ConsumerGroup,
		IndexName: cfg.Search.IndexName,
		Indexer:   indexer,
		Tracer:    tel.Tracer,
		LagGauge:  tel.KafkaLag,
		Logger:    logger,
	})

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		if err := kafkaConsumer.Run(ctx); err != nil {
			logger.Error("kafka consumer exited with error", "err", err)
		}
	}()

	eurekaClient := discovery.NewClient(discovery.Options{
		EurekaURL:       cfg.EurekaURL,
		AppName:         "SEARCH-SERVICE",
		Port:            cfg.ServerPort,
		RenewalInterval: discovery.DefaultRenewalInterval,
		Logger:          logger,
	})
	eurekaClient.Start(ctx)

	router := handler.NewRouter(handler.Options{
		Searcher:      searchSvc,
		ConfigManager: cfgManager,
		HealthCheck: func(hcCtx context.Context) (es.HealthStatus, error) {
			return es.ClusterHealth(hcCtx, esClient)
		},
		Telemetry:        tel,
		VerifierProvider: verifierProvider,
		Logger:           logger,
	})

	addr := fmt.Sprintf(":%d", cfg.ServerPort)
	srv := &http.Server{
		Addr:              addr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("search-service listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("http server failed", "err", err)
		stop()
	}

	shCtx, shCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shCancel()

	eurekaClient.Stop(shCtx)
	if err := srv.Shutdown(shCtx); err != nil {
		logger.Warn("http server shutdown error", "err", err)
	}
	<-consumerDone
	logger.Info("search-service stopped")
}
