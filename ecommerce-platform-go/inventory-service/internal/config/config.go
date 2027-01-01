package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	AppName                         = "inventory-service"
	DefaultProfile                  = "dev"
	DefaultConfigURL                = "http://localhost:8888"
	DefaultServerPort               = 8083
	DefaultDBURL                    = "jdbc:postgresql://localhost:5435/inventorydb"
	DefaultDBUser                   = "inventorydb"
	DefaultDBPassword               = "inventorydb"
	DefaultDBMaxConns               = 16
	DefaultDBConnTimeoutMS          = 3000
	DefaultKafkaBrokers             = "localhost:9092"
	DefaultConsumerGroup            = "inventory-service"
	DefaultOrderPlacedTopic         = "ecommerce.order.placed"
	DefaultInventoryReservedTopic   = "ecommerce.inventory.reserved"
	DefaultInventoryFailedTopic     = "ecommerce.inventory.failed"
	DefaultPaymentCompletedTopic    = "ecommerce.payment.completed"
	DefaultOrderCancelledTopic      = "ecommerce.order.cancelled"
	DefaultEurekaURL                = "http://localhost:8761/eureka/"
	DefaultJWTIssuer                = "ecommerce"
	DefaultZipkinURL                = "http://localhost:9411/api/v2/spans"
	DefaultOutboxEnabled            = true
	DefaultOutboxBatchSize          = 100
	DefaultOutboxPollMS             = 500
	DefaultJWTSecretDev             = "dev-only-signing-key-not-used-anywhere-else-0123456789"

	RetryMaxAttempts = 6
	RetryInitial     = 1 * time.Second
	RetryMultiplier  = 1.5
	RetryMaxInterval = 8 * time.Second
)

// Config holds the fully resolved runtime configuration for inventory-service.
type Config struct {
	AppName         string
	Profile         string
	ConfigServerURL string
	ServerPort      int
	EurekaURL       string
	ZipkinEndpoint  string
	DB              DBConfig
	Kafka           KafkaConfig
	Outbox          OutboxConfig
	JWT             JWTConfig
}

type DBConfig struct {
	RawURL            string
	Username          string
	Password          string
	MaxOpenConns      int
	ConnectionTimeout time.Duration
}

// DSN converts a raw JDBC or Postgres URL into a pgx-compatible URL, injecting
// username/password and connect_timeout if absent.
func (d DBConfig) DSN() (string, error) {
	raw := strings.TrimSpace(d.RawURL)
	if raw == "" {
		return "", errors.New("database URL is empty")
	}
	raw = strings.TrimPrefix(raw, "jdbc:")
	if strings.HasPrefix(raw, "postgresql://") || strings.HasPrefix(raw, "postgres://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("parse database URL: %w", err)
		}
		if u.User == nil && d.Username != "" {
			if d.Password != "" {
				u.User = url.UserPassword(d.Username, d.Password)
			} else {
				u.User = url.User(d.Username)
			}
		} else if u.User != nil {
			user := u.User.Username()
			pass, hasPass := u.User.Password()
			if user == "" && d.Username != "" {
				user = d.Username
			}
			if !hasPass && d.Password != "" {
				pass = d.Password
			}
			if pass != "" {
				u.User = url.UserPassword(user, pass)
			} else if user != "" {
				u.User = url.User(user)
			}
		}
		q := u.Query()
		if q.Get("connect_timeout") == "" {
			secs := int(d.ConnectionTimeout / time.Second)
			if secs <= 0 {
				secs = 3
			}
			q.Set("connect_timeout", strconv.Itoa(secs))
		}
		if q.Get("sslmode") == "" {
			q.Set("sslmode", "disable")
		}
		u.RawQuery = q.Encode()
		return u.String(), nil
	}
	return raw, nil
}

type KafkaConfig struct {
	BootstrapServers       []string
	GroupID                string
	OrderPlacedTopic       string
	InventoryReservedTopic string
	InventoryFailedTopic   string
	PaymentCompletedTopic  string
	OrderCancelledTopic    string
}

type OutboxConfig struct {
	Enabled      bool
	PollInterval time.Duration
	BatchSize    int
}

type JWTConfig struct {
	Secret string
	Issuer string
}

// Redacted returns a secret-safe map suitable for GET /actuator/env.
func (c *Config) Redacted() map[string]any {
	return map[string]any{
		"spring.application.name":               c.AppName,
		"spring.profiles.active":                c.Profile,
		"config.server.url":                     c.ConfigServerURL,
		"server.port":                           c.ServerPort,
		"eureka.client.service-url.defaultZone": c.EurekaURL,
		"management.zipkin.tracing.endpoint":    c.ZipkinEndpoint,
		"spring.datasource.url":                 c.DB.RawURL,
		"spring.datasource.username":            c.DB.Username,
		"spring.datasource.password":            "******",
		"spring.datasource.hikari.maximum-pool-size": c.DB.MaxOpenConns,
		"spring.kafka.bootstrap-servers":        strings.Join(c.Kafka.BootstrapServers, ","),
		"app.kafka.groups.inventory":            c.Kafka.GroupID,
		"app.kafka.topics.order-placed":         c.Kafka.OrderPlacedTopic,
		"app.kafka.topics.inventory-reserved":   c.Kafka.InventoryReservedTopic,
		"app.kafka.topics.inventory-failed":     c.Kafka.InventoryFailedTopic,
		"app.kafka.topics.payment-completed":    c.Kafka.PaymentCompletedTopic,
		"app.kafka.topics.order-cancelled":      c.Kafka.OrderCancelledTopic,
		"app.outbox.enabled":                    c.Outbox.Enabled,
		"app.outbox.poll-interval-ms":           c.Outbox.PollInterval.Milliseconds(),
		"app.outbox.batch-size":                 c.Outbox.BatchSize,
		"app.jwt.issuer":                        c.JWT.Issuer,
		"app.jwt.secret":                        "******",
	}
}

// Loader fetches a Config from a remote config-server or test double.
type Loader interface {
	Load(ctx context.Context) (*Config, error)
}

// Manager provides lock-free atomic reads and hot refresh for /actuator/refresh.
type Manager struct {
	current atomic.Pointer[Config]
	loader  Loader
}

func NewManager(initial *Config, loader Loader) (*Manager, error) {
	if initial == nil {
		return nil, errors.New("initial config is required")
	}
	m := &Manager{loader: loader}
	m.current.Store(initial)
	return m, nil
}

func (m *Manager) Get() *Config {
	return m.current.Load()
}

func (m *Manager) Refresh(ctx context.Context) (*Config, error) {
	if m.loader == nil {
		return m.Get(), nil
	}
	next, err := m.loader.Load(ctx)
	if err != nil {
		return nil, err
	}
	m.current.Store(next)
	return next, nil
}

// ConfigServerLoader fetches GET {CONFIG_SERVER_URL}/inventory-service/{SPRING_PROFILES_ACTIVE}
// with 6-attempt exponential backoff (1s initial, 1.5x, max 8s, fail-fast).
type ConfigServerLoader struct {
	configURL  string
	profile    string
	httpClient *http.Client
	sleepFn    func(ctx context.Context, d time.Duration) error
	logger     *slog.Logger
}

func NewConfigServerLoader(logger *slog.Logger) *ConfigServerLoader {
	if logger == nil {
		logger = slog.Default()
	}
	cfgURL := strings.TrimRight(envOrDefault("CONFIG_SERVER_URL", DefaultConfigURL), "/")
	profile := envOrDefault("SPRING_PROFILES_ACTIVE", DefaultProfile)
	return &ConfigServerLoader{
		configURL:  cfgURL,
		profile:    profile,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		sleepFn:    sleepWithContext,
		logger:     logger,
	}
}

// NewConfigServerLoaderWithOptions constructs a loader with injectable URL, profile, client, and sleep (for tests).
func NewConfigServerLoaderWithOptions(configURL, profile string, hc *http.Client, sleepFn func(ctx context.Context, d time.Duration) error, logger *slog.Logger) *ConfigServerLoader {
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Second}
	}
	if sleepFn == nil {
		sleepFn = sleepWithContext
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ConfigServerLoader{
		configURL:  strings.TrimRight(configURL, "/"),
		profile:    profile,
		httpClient: hc,
		sleepFn:    sleepFn,
		logger:     logger,
	}
}

func (l *ConfigServerLoader) Load(ctx context.Context) (*Config, error) {
	endpoint := fmt.Sprintf("%s/%s/%s", l.configURL, AppName, l.profile)
	var lastErr error
	delay := RetryInitial

	for attempt := 1; attempt <= RetryMaxAttempts; attempt++ {
		props, err := l.fetch(ctx, endpoint)
		if err == nil {
			cfg := BuildFromProps(props, l.configURL, l.profile)
			l.logger.Info("loaded configuration from config-server",
				"url", endpoint, "attempt", attempt, "port", cfg.ServerPort)
			return cfg, nil
		}
		lastErr = err
		l.logger.Warn("config-server fetch failed",
			"url", endpoint, "attempt", attempt, "maxAttempts", RetryMaxAttempts, "err", err)
		if attempt < RetryMaxAttempts {
			if sErr := l.sleepFn(ctx, delay); sErr != nil {
				return nil, fmt.Errorf("config fetch interrupted: %w", sErr)
			}
			next := time.Duration(float64(delay) * RetryMultiplier)
			if next > RetryMaxInterval {
				next = RetryMaxInterval
			}
			delay = next
		}
	}
	return nil, fmt.Errorf("failed to load config from %s after %d attempts: %w", endpoint, RetryMaxAttempts, lastErr)
}

type configServerResponse struct {
	Name            string   `json:"name"`
	Profiles        []string `json:"profiles"`
	PropertySources []struct {
		Name   string         `json:"name"`
		Source map[string]any `json:"source"`
	} `json:"propertySources"`
}

func (l *ConfigServerLoader) fetch(ctx context.Context, endpoint string) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := l.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var csr configServerResponse
	if err := json.Unmarshal(body, &csr); err != nil {
		return nil, fmt.Errorf("decode config-server response: %w", err)
	}

	// PropertySources are ordered highest-precedence first by Spring Cloud Config Server.
	props := make(map[string]string)
	for i := len(csr.PropertySources) - 1; i >= 0; i-- {
		for k, v := range csr.PropertySources[i].Source {
			props[k] = stringify(v)
		}
	}
	return props, nil
}

// BuildFromProps resolves Spring ${VAR:default} placeholders and applies environment overrides.
func BuildFromProps(props map[string]string, configURL, profile string) *Config {
	get := func(key, fallback string) string {
		if v, ok := props[key]; ok && strings.TrimSpace(v) != "" {
			return ResolvePlaceholders(v)
		}
		return fallback
	}

	portStr := envOrDefault("SERVER_PORT", get("server.port", strconv.Itoa(DefaultServerPort)))
	port, err := strconv.Atoi(strings.TrimSpace(portStr))
	if err != nil || port <= 0 {
		port = DefaultServerPort
	}

	dbURL := envOrDefault("DB_URL", get("spring.datasource.url", DefaultDBURL))
	dbUser := envOrDefault("SPRING_DATASOURCE_USERNAME", get("spring.datasource.username", DefaultDBUser))
	dbPass := envOrDefault("SPRING_DATASOURCE_PASSWORD", get("spring.datasource.password", DefaultDBPassword))
	maxConnsStr := get("spring.datasource.hikari.maximum-pool-size", strconv.Itoa(DefaultDBMaxConns))
	maxConns, err := strconv.Atoi(strings.TrimSpace(maxConnsStr))
	if err != nil || maxConns <= 0 {
		maxConns = DefaultDBMaxConns
	}
	connTimeoutMS, err := strconv.Atoi(strings.TrimSpace(get("spring.datasource.hikari.connection-timeout", strconv.Itoa(DefaultDBConnTimeoutMS))))
	if err != nil || connTimeoutMS <= 0 {
		connTimeoutMS = DefaultDBConnTimeoutMS
	}

	rawBrokers := envOrDefault("KAFKA_BOOTSTRAP_SERVERS", get("spring.kafka.bootstrap-servers", DefaultKafkaBrokers))
	var brokers []string
	for _, b := range strings.Split(rawBrokers, ",") {
		if t := strings.TrimSpace(b); t != "" {
			brokers = append(brokers, t)
		}
	}
	if len(brokers) == 0 {
		brokers = []string{DefaultKafkaBrokers}
	}

	outboxEnabled := DefaultOutboxEnabled
	if v := envOrDefault("OUTBOX_ENABLED", get("app.outbox.enabled", strconv.FormatBool(DefaultOutboxEnabled))); v != "" {
		if parsed, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			outboxEnabled = parsed
		}
	}
	outboxPollMS, err := strconv.Atoi(strings.TrimSpace(get("app.outbox.poll-interval-ms", strconv.Itoa(DefaultOutboxPollMS))))
	if err != nil || outboxPollMS <= 0 {
		outboxPollMS = DefaultOutboxPollMS
	}
	outboxBatchSize, err := strconv.Atoi(strings.TrimSpace(get("app.outbox.batch-size", strconv.Itoa(DefaultOutboxBatchSize))))
	if err != nil || outboxBatchSize <= 0 {
		outboxBatchSize = DefaultOutboxBatchSize
	}

	jwtSecret := envOrDefault("JWT_SECRET", get("app.jwt.secret", ""))
	if jwtSecret == "" && strings.EqualFold(profile, "dev") {
		jwtSecret = DefaultJWTSecretDev
	}
	jwtIssuer := get("app.jwt.issuer", DefaultJWTIssuer)

	eurekaURL := envOrDefault("EUREKA_URL", get("eureka.client.service-url.defaultZone", DefaultEurekaURL))
	zipkinURL := envOrDefault("ZIPKIN_ENDPOINT", get("management.zipkin.tracing.endpoint", DefaultZipkinURL))

	return &Config{
		AppName:         AppName,
		Profile:         profile,
		ConfigServerURL: configURL,
		ServerPort:      port,
		EurekaURL:       eurekaURL,
		ZipkinEndpoint:  zipkinURL,
		DB: DBConfig{
			RawURL:            dbURL,
			Username:          dbUser,
			Password:          dbPass,
			MaxOpenConns:      maxConns,
			ConnectionTimeout: time.Duration(connTimeoutMS) * time.Millisecond,
		},
		Kafka: KafkaConfig{
			BootstrapServers:       brokers,
			GroupID:                get("app.kafka.groups.inventory", DefaultConsumerGroup),
			OrderPlacedTopic:       get("app.kafka.topics.order-placed", DefaultOrderPlacedTopic),
			InventoryReservedTopic: get("app.kafka.topics.inventory-reserved", DefaultInventoryReservedTopic),
			InventoryFailedTopic:   get("app.kafka.topics.inventory-failed", DefaultInventoryFailedTopic),
			PaymentCompletedTopic:  get("app.kafka.topics.payment-completed", DefaultPaymentCompletedTopic),
			OrderCancelledTopic:    get("app.kafka.topics.order-cancelled", DefaultOrderCancelledTopic),
		},
		Outbox: OutboxConfig{
			Enabled:      outboxEnabled,
			PollInterval: time.Duration(outboxPollMS) * time.Millisecond,
			BatchSize:    outboxBatchSize,
		},
		JWT: JWTConfig{
			Secret: jwtSecret,
			Issuer: jwtIssuer,
		},
	}
}

// ResolvePlaceholders expands `${VAR:default}` and `${VAR}` patterns using os.LookupEnv.
func ResolvePlaceholders(input string) string {
	var out strings.Builder
	s := input
	for {
		start := strings.Index(s, "${")
		if start < 0 {
			out.WriteString(s)
			break
		}
		out.WriteString(s[:start])
		end := strings.IndexByte(s[start+2:], '}')
		if end < 0 {
			out.WriteString(s[start:])
			break
		}
		expr := s[start+2 : start+2+end]
		name, def, hasDef := strings.Cut(expr, ":")
		if val, ok := os.LookupEnv(name); ok && val != "" {
			out.WriteString(val)
		} else if hasDef {
			out.WriteString(def)
		}
		s = s[start+2+end+1:]
	}
	return out.String()
}

func envOrDefault(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return v
	}
	return fallback
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	case nil:
		return ""
	default:
		return fmt.Sprint(t)
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
