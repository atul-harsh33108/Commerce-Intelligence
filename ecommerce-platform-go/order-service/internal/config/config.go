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
	AppName                = "order-service"
	DefaultProfile         = "dev"
	DefaultConfigURL       = "http://localhost:8888"
	DefaultServerPort      = 8084
	DefaultDBURL           = "jdbc:postgresql://localhost:5436/orderdb"
	DefaultDBUser          = "orderdb"
	DefaultDBPassword      = "orderdb"
	DefaultDBMaxConns      = 20
	DefaultDBConnTimeoutMS = 3000
	DefaultKafkaBrokers    = "localhost:9092"
	DefaultConsumerGroup   = "order-service"
	DefaultEurekaURL       = "http://localhost:8761/eureka/"
	DefaultJWTIssuer       = "ecommerce"
	DefaultZipkinURL       = "http://localhost:9411/api/v2/spans"

	DefaultOutboxEnabled    = true
	DefaultOutboxBatchSize  = 100
	DefaultOutboxPollMS     = 500
	DefaultSagaTimeout      = 2 * time.Minute
	DefaultRecoveryEnabled  = true
	DefaultRecoveryInterval = 30 * time.Second

	DefaultTopicOrderPlaced       = "ecommerce.order.placed"
	DefaultTopicInventoryReserved = "ecommerce.inventory.reserved"
	DefaultTopicInventoryFailed   = "ecommerce.inventory.failed"
	DefaultTopicPaymentCompleted  = "ecommerce.payment.completed"
	DefaultTopicPaymentFailed     = "ecommerce.payment.failed"
	DefaultTopicOrderConfirmed    = "ecommerce.order.confirmed"
	DefaultTopicOrderCancelled    = "ecommerce.order.cancelled"

	RetryMaxAttempts = 6
	RetryInitial     = 1 * time.Second
	RetryMultiplier  = 1.5
	RetryMaxInterval = 8 * time.Second
)

// Config holds the fully resolved runtime configuration for order-service.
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
	Saga            SagaConfig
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

type KafkaTopics struct {
	OrderPlaced       string
	InventoryReserved string
	InventoryFailed   string
	PaymentCompleted  string
	PaymentFailed     string
	OrderConfirmed    string
	OrderCancelled    string
}

// OwnedTopics returns the topics published by order-service.
func (t KafkaTopics) OwnedTopics() []string {
	return []string{t.OrderPlaced, t.OrderConfirmed, t.OrderCancelled}
}

// OwnedDLTs returns the dead-letter topics for order-service consumers.
func (t KafkaTopics) OwnedDLTs(group string) []string {
	return []string{
		t.InventoryReserved + "." + group + ".DLT",
		t.InventoryFailed + "." + group + ".DLT",
		t.PaymentCompleted + "." + group + ".DLT",
		t.PaymentFailed + "." + group + ".DLT",
	}
}

type KafkaConfig struct {
	BootstrapServers []string
	ConsumerGroup    string
	Topics           KafkaTopics
}

type OutboxConfig struct {
	Enabled      bool
	BatchSize    int
	PollInterval time.Duration
}

type SagaConfig struct {
	Timeout          time.Duration
	RecoveryEnabled  bool
	RecoveryInterval time.Duration
}

type JWTConfig struct {
	Secret            string
	Issuer            string
	ExpirationMinutes int
}

// Loader fetches a Config (from config-server or an injected test stub).
type Loader interface {
	Load(ctx context.Context) (*Config, error)
}

// Manager provides lock-free atomic reads and hot-reload of Config.
type Manager struct {
	loader Loader
	cur    atomic.Pointer[Config]
}

func NewManager(initial *Config, loader Loader) (*Manager, error) {
	if initial == nil {
		return nil, errors.New("initial config must not be nil")
	}
	if err := initial.Validate(); err != nil {
		return nil, err
	}
	m := &Manager{loader: loader}
	m.cur.Store(initial)
	return m, nil
}

func (m *Manager) Get() *Config {
	return m.cur.Load()
}

func (m *Manager) Refresh(ctx context.Context) (*Config, error) {
	if m.loader == nil {
		return nil, errors.New("no config loader configured for refresh")
	}
	next, err := m.loader.Load(ctx)
	if err != nil {
		return nil, err
	}
	if err := next.Validate(); err != nil {
		return nil, err
	}
	m.cur.Store(next)
	return next, nil
}

func (c *Config) Validate() error {
	if len([]byte(c.JWT.Secret)) < 32 {
		return fmt.Errorf("app.jwt.secret must be at least 32 bytes, got %d", len([]byte(c.JWT.Secret)))
	}
	if strings.TrimSpace(c.JWT.Issuer) == "" {
		return errors.New("app.jwt.issuer must not be empty")
	}
	if c.ServerPort <= 0 || c.ServerPort > 65535 {
		return fmt.Errorf("invalid server port: %d", c.ServerPort)
	}
	if _, err := c.DB.DSN(); err != nil {
		return fmt.Errorf("invalid database config: %w", err)
	}
	if c.Outbox.BatchSize <= 0 {
		return fmt.Errorf("invalid app.outbox.batch-size: %d", c.Outbox.BatchSize)
	}
	if c.Saga.Timeout <= 0 {
		return fmt.Errorf("invalid app.saga.timeout: %s", c.Saga.Timeout)
	}
	if c.Kafka.ConsumerGroup == "" {
		return errors.New("kafka consumer group must not be empty")
	}
	return nil
}

// SafeEnv returns a redacted configuration summary suitable for /actuator/env.
func (c *Config) SafeEnv() map[string]any {
	return map[string]any{
		"application":          c.AppName,
		"profile":              c.Profile,
		"configServerUrl":      c.ConfigServerURL,
		"serverPort":           c.ServerPort,
		"eurekaUrl":            c.EurekaURL,
		"zipkinEndpoint":       c.ZipkinEndpoint,
		"dbUrl":                redactURL(c.DB.RawURL),
		"dbUsername":           c.DB.Username,
		"dbPassword":           "[REDACTED]",
		"dbMaxOpenConns":       c.DB.MaxOpenConns,
		"dbConnectionTimeout":  c.DB.ConnectionTimeout.String(),
		"kafkaBrokers":         c.Kafka.BootstrapServers,
		"kafkaConsumerGroup":   c.Kafka.ConsumerGroup,
		"outboxEnabled":        c.Outbox.Enabled,
		"outboxBatchSize":      c.Outbox.BatchSize,
		"outboxPollInterval":   c.Outbox.PollInterval.String(),
		"sagaTimeout":          c.Saga.Timeout.String(),
		"sagaRecoveryEnabled":  c.Saga.RecoveryEnabled,
		"sagaRecoveryInterval": c.Saga.RecoveryInterval.String(),
		"jwtIssuer":            c.JWT.Issuer,
		"jwtSecret":            "[REDACTED]",
		"jwtSecretLength":      len([]byte(c.JWT.Secret)),
	}
}

func redactURL(raw string) string {
	clean := strings.TrimPrefix(raw, "jdbc:")
	u, err := url.Parse(clean)
	if err != nil {
		return "[REDACTED]"
	}
	if u.User != nil {
		u.User = url.UserPassword(u.User.Username(), "REDACTED")
	}
	return u.String()
}

// DefaultConfig returns baseline platform defaults (JWT secret must still be supplied).
func DefaultConfig() *Config {
	return &Config{
		AppName:         AppName,
		Profile:         DefaultProfile,
		ConfigServerURL: DefaultConfigURL,
		ServerPort:      DefaultServerPort,
		EurekaURL:       DefaultEurekaURL,
		ZipkinEndpoint:  DefaultZipkinURL,
		DB: DBConfig{
			RawURL:            DefaultDBURL,
			Username:          DefaultDBUser,
			Password:          DefaultDBPassword,
			MaxOpenConns:      DefaultDBMaxConns,
			ConnectionTimeout: DefaultDBConnTimeoutMS * time.Millisecond,
		},
		Kafka: KafkaConfig{
			BootstrapServers: []string{DefaultKafkaBrokers},
			ConsumerGroup:    DefaultConsumerGroup,
			Topics: KafkaTopics{
				OrderPlaced:       DefaultTopicOrderPlaced,
				InventoryReserved: DefaultTopicInventoryReserved,
				InventoryFailed:   DefaultTopicInventoryFailed,
				PaymentCompleted:  DefaultTopicPaymentCompleted,
				PaymentFailed:     DefaultTopicPaymentFailed,
				OrderConfirmed:    DefaultTopicOrderConfirmed,
				OrderCancelled:    DefaultTopicOrderCancelled,
			},
		},
		Outbox: OutboxConfig{
			Enabled:      DefaultOutboxEnabled,
			BatchSize:    DefaultOutboxBatchSize,
			PollInterval: DefaultOutboxPollMS * time.Millisecond,
		},
		Saga: SagaConfig{
			Timeout:          DefaultSagaTimeout,
			RecoveryEnabled:  DefaultRecoveryEnabled,
			RecoveryInterval: DefaultRecoveryInterval,
		},
		JWT: JWTConfig{
			Issuer:            DefaultJWTIssuer,
			ExpirationMinutes: 60,
		},
	}
}

// ConfigServerLoader fetches config from config-server with fail-fast retry.
type ConfigServerLoader struct {
	BaseURL     string
	Profile     string
	HTTPClient  *http.Client
	MaxAttempts int
	InitialWait time.Duration
	Multiplier  float64
	MaxWait     time.Duration
	LookupEnv   func(string) (string, bool)
	Logger      *slog.Logger
}

func NewConfigServerLoader(logger *slog.Logger) *ConfigServerLoader {
	baseURL := envOrDefault("CONFIG_SERVER_URL", DefaultConfigURL)
	profile := envOrDefault("SPRING_PROFILES_ACTIVE", DefaultProfile)
	if logger == nil {
		logger = slog.Default()
	}
	return &ConfigServerLoader{
		BaseURL:     strings.TrimRight(baseURL, "/"),
		Profile:     profile,
		HTTPClient:  &http.Client{Timeout: 5 * time.Second},
		MaxAttempts: RetryMaxAttempts,
		InitialWait: RetryInitial,
		Multiplier:  RetryMultiplier,
		MaxWait:     RetryMaxInterval,
		LookupEnv:   os.LookupEnv,
		Logger:      logger,
	}
}

type configServerResponse struct {
	Name            string           `json:"name"`
	Profiles        []string         `json:"profiles"`
	Merged          map[string]any   `json:"merged"`
	PropertySources []propertySource `json:"propertySources"`
}

type propertySource struct {
	Name   string         `json:"name"`
	Source map[string]any `json:"source"`
}

func (l *ConfigServerLoader) Load(ctx context.Context) (*Config, error) {
	targetURL := fmt.Sprintf("%s/%s/%s", strings.TrimRight(l.BaseURL, "/"), AppName, l.Profile)
	client := l.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	maxAttempts := l.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = RetryMaxAttempts
	}
	wait := l.InitialWait
	if wait <= 0 {
		wait = RetryInitial
	}
	mult := l.Multiplier
	if mult <= 0 {
		mult = RetryMultiplier
	}
	maxWait := l.MaxWait
	if maxWait <= 0 {
		maxWait = RetryMaxInterval
	}
	lookup := l.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	logger := l.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, fmt.Errorf("build config-server request: %w", err)
		}
		resp, err := client.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				lastErr = fmt.Errorf("read config-server response: %w", readErr)
			} else if resp.StatusCode != http.StatusOK {
				lastErr = fmt.Errorf("config-server returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			} else {
				cfg, parseErr := ParseConfigServerPayload(body, l.BaseURL, l.Profile, lookup)
				if parseErr != nil {
					return nil, parseErr
				}
				return cfg, nil
			}
		} else {
			lastErr = err
		}

		if attempt == maxAttempts {
			break
		}
		logger.Warn("config-server fetch failed, retrying",
			"attempt", attempt,
			"maxAttempts", maxAttempts,
			"retryIn", wait.String(),
			"url", targetURL,
			"err", lastErr,
		)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		nextWait := time.Duration(float64(wait) * mult)
		if nextWait > maxWait {
			nextWait = maxWait
		}
		wait = nextWait
	}
	return nil, fmt.Errorf("config-server unreachable after %d attempts (%s): %w", maxAttempts, targetURL, lastErr)
}

// ParseConfigServerPayload parses either `merged` or `propertySources` from config-server,
// resolves `${VAR:default}` placeholders, and applies explicit environment overrides.
func ParseConfigServerPayload(body []byte, baseURL, profile string, lookup func(string) (string, bool)) (*Config, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	var payload configServerResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode config-server JSON: %w", err)
	}

	flat := make(map[string]any)
	for i := len(payload.PropertySources) - 1; i >= 0; i-- {
		for k, v := range payload.PropertySources[i].Source {
			flat[k] = v
		}
	}
	if payload.Merged != nil {
		flattenMap("", payload.Merged, flat)
	}

	resolve := func(raw string) string {
		return ResolvePlaceholders(raw, lookup, flat)
	}

	cfg := DefaultConfig()
	cfg.ConfigServerURL = baseURL
	cfg.Profile = profile

	if v := getString(flat, "server.port"); v != "" {
		if p, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.ServerPort = p
		}
	}
	if v := getString(flat, "eureka.client.service-url.defaultZone"); v != "" {
		cfg.EurekaURL = resolve(v)
	}
	if v := getString(flat, "management.zipkin.tracing.endpoint"); v != "" {
		cfg.ZipkinEndpoint = resolve(v)
	}
	if v := getString(flat, "spring.datasource.url"); v != "" {
		cfg.DB.RawURL = resolve(v)
	}
	if v := getString(flat, "spring.datasource.username"); v != "" {
		cfg.DB.Username = resolve(v)
	}
	if v := getString(flat, "spring.datasource.password"); v != "" {
		cfg.DB.Password = resolve(v)
	}
	if v := getString(flat, "spring.datasource.hikari.maximum-pool-size"); v != "" {
		if n, err := strconv.Atoi(resolve(v)); err == nil && n > 0 {
			cfg.DB.MaxOpenConns = n
		}
	}
	if v := getString(flat, "spring.datasource.hikari.connection-timeout"); v != "" {
		if ms, err := strconv.Atoi(resolve(v)); err == nil && ms > 0 {
			cfg.DB.ConnectionTimeout = time.Duration(ms) * time.Millisecond
		}
	}
	if v := getString(flat, "spring.kafka.bootstrap-servers"); v != "" {
		if list := splitTrim(resolve(v)); len(list) > 0 {
			cfg.Kafka.BootstrapServers = list
		}
	}
	if v := getString(flat, "spring.kafka.consumer.group-id"); v != "" {
		cfg.Kafka.ConsumerGroup = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.order-placed"); v != "" {
		cfg.Kafka.Topics.OrderPlaced = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.inventory-reserved"); v != "" {
		cfg.Kafka.Topics.InventoryReserved = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.inventory-failed"); v != "" {
		cfg.Kafka.Topics.InventoryFailed = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.payment-completed"); v != "" {
		cfg.Kafka.Topics.PaymentCompleted = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.payment-failed"); v != "" {
		cfg.Kafka.Topics.PaymentFailed = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.order-confirmed"); v != "" {
		cfg.Kafka.Topics.OrderConfirmed = resolve(v)
	}
	if v := getString(flat, "app.kafka.topics.order-cancelled"); v != "" {
		cfg.Kafka.Topics.OrderCancelled = resolve(v)
	}
	if v := getString(flat, "app.outbox.enabled"); v != "" {
		if b, err := strconv.ParseBool(resolve(v)); err == nil {
			cfg.Outbox.Enabled = b
		}
	}
	if v := getString(flat, "app.outbox.batch-size"); v != "" {
		if n, err := strconv.Atoi(resolve(v)); err == nil && n > 0 {
			cfg.Outbox.BatchSize = n
		}
	}
	if v := getString(flat, "app.outbox.poll-interval-ms"); v != "" {
		if ms, err := strconv.Atoi(resolve(v)); err == nil && ms > 0 {
			cfg.Outbox.PollInterval = time.Duration(ms) * time.Millisecond
		}
	}
	if v := getString(flat, "app.saga.timeout"); v != "" {
		if d, err := ParseDuration(resolve(v)); err == nil && d > 0 {
			cfg.Saga.Timeout = d
		}
	}
	if v := getString(flat, "app.saga.recovery-enabled"); v != "" {
		if b, err := strconv.ParseBool(resolve(v)); err == nil {
			cfg.Saga.RecoveryEnabled = b
		}
	}
	if v := getString(flat, "app.saga.recovery-interval-ms"); v != "" {
		if ms, err := strconv.Atoi(resolve(v)); err == nil && ms > 0 {
			cfg.Saga.RecoveryInterval = time.Duration(ms) * time.Millisecond
		}
	}
	if v := getString(flat, "app.jwt.secret"); v != "" {
		cfg.JWT.Secret = resolve(v)
	}
	if v := getString(flat, "app.jwt.issuer"); v != "" {
		cfg.JWT.Issuer = resolve(v)
	}
	if v := getString(flat, "app.jwt.expiration-minutes"); v != "" {
		if m, err := strconv.Atoi(resolve(v)); err == nil && m > 0 {
			cfg.JWT.ExpirationMinutes = m
		}
	}

	// Explicit environment variable overrides (highest precedence).
	if v, ok := lookup("SERVER_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.ServerPort = p
		}
	}
	if v, ok := lookup("DB_URL"); ok && strings.TrimSpace(v) != "" {
		cfg.DB.RawURL = strings.TrimSpace(v)
	}
	if v, ok := lookup("SPRING_DATASOURCE_USERNAME"); ok && strings.TrimSpace(v) != "" {
		cfg.DB.Username = strings.TrimSpace(v)
	}
	if v, ok := lookup("SPRING_DATASOURCE_PASSWORD"); ok && v != "" {
		cfg.DB.Password = v
	}
	if v, ok := lookup("KAFKA_BOOTSTRAP_SERVERS"); ok && strings.TrimSpace(v) != "" {
		if list := splitTrim(v); len(list) > 0 {
			cfg.Kafka.BootstrapServers = list
		}
	}
	if v, ok := lookup("EUREKA_URL"); ok && strings.TrimSpace(v) != "" {
		cfg.EurekaURL = strings.TrimSpace(v)
	}
	if v, ok := lookup("JWT_SECRET"); ok && v != "" {
		cfg.JWT.Secret = v
	}
	if v, ok := lookup("ZIPKIN_ENDPOINT"); ok && strings.TrimSpace(v) != "" {
		cfg.ZipkinEndpoint = strings.TrimSpace(v)
	}
	if v, ok := lookup("OUTBOX_ENABLED"); ok && strings.TrimSpace(v) != "" {
		if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			cfg.Outbox.Enabled = b
		}
	}
	if v, ok := lookup("SAGA_RECOVERY_ENABLED"); ok && strings.TrimSpace(v) != "" {
		if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			cfg.Saga.RecoveryEnabled = b
		}
	}

	return cfg, nil
}

// ParseDuration parses either Go duration strings ("2m", "500ms", "30s") or
// ISO-8601 duration strings ("PT2M", "PT30S", "PT0.05S").
func ParseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty duration")
	}
	if strings.HasPrefix(s, "P") || strings.HasPrefix(s, "p") {
		return parseISO8601Duration(strings.ToUpper(s))
	}
	return time.ParseDuration(s)
}

func parseISO8601Duration(s string) (time.Duration, error) {
	if !strings.HasPrefix(s, "P") {
		return 0, fmt.Errorf("invalid ISO-8601 duration: %q", s)
	}
	rest := s[1:]
	var total time.Duration
	inTime := false
	numStart := -1

	for i := 0; i < len(rest); i++ {
		ch := rest[i]
		if ch == 'T' {
			if inTime || numStart >= 0 {
				return 0, fmt.Errorf("invalid ISO-8601 duration: %q", s)
			}
			inTime = true
			continue
		}
		if (ch >= '0' && ch <= '9') || ch == '.' {
			if numStart < 0 {
				numStart = i
			}
			continue
		}
		if numStart < 0 {
			return 0, fmt.Errorf("invalid ISO-8601 duration: %q", s)
		}
		val, err := strconv.ParseFloat(rest[numStart:i], 64)
		if err != nil {
			return 0, fmt.Errorf("invalid ISO-8601 duration number in %q: %w", s, err)
		}
		numStart = -1
		switch {
		case !inTime && ch == 'D':
			total += time.Duration(val * float64(24*time.Hour))
		case inTime && ch == 'H':
			total += time.Duration(val * float64(time.Hour))
		case inTime && ch == 'M':
			total += time.Duration(val * float64(time.Minute))
		case inTime && ch == 'S':
			total += time.Duration(val * float64(time.Second))
		default:
			return 0, fmt.Errorf("unsupported ISO-8601 duration unit %q in %q", string(ch), s)
		}
	}
	if numStart >= 0 {
		return 0, fmt.Errorf("trailing number in ISO-8601 duration: %q", s)
	}
	return total, nil
}

// ResolvePlaceholders expands `${VAR:default}` and `${VAR}` placeholders against env and props.
func ResolvePlaceholders(s string, lookup func(string) (string, bool), props map[string]any) string {
	const sentinel = "\x00ESC_OPEN_BRACE\x00"
	s = strings.ReplaceAll(s, `$\{`, sentinel)

	for iter := 0; iter < 6; iter++ {
		if !strings.Contains(s, "${") {
			break
		}
		var b strings.Builder
		changed := false
		pos := 0
		for pos < len(s) {
			start := strings.Index(s[pos:], "${")
			if start < 0 {
				b.WriteString(s[pos:])
				break
			}
			start += pos
			b.WriteString(s[pos:start])
			end := findMatchingBrace(s, start+2)
			if end < 0 {
				b.WriteString(s[start:])
				break
			}
			expr := s[start+2 : end]
			key, def, hasDef := strings.Cut(expr, ":")
			var replacement string
			var found bool
			if lookup != nil {
				if val, ok := lookup(key); ok {
					replacement, found = val, true
				}
			}
			if !found && props != nil {
				if val, ok := props[key]; ok && val != nil {
					replacement, found = fmt.Sprint(val), true
				}
			}
			if !found && hasDef {
				replacement, found = def, true
			}
			if found {
				b.WriteString(replacement)
				changed = true
			} else {
				b.WriteString(s[start : end+1])
			}
			pos = end + 1
		}
		s = b.String()
		if !changed {
			break
		}
	}
	return strings.ReplaceAll(s, sentinel, "${")
}

func findMatchingBrace(s string, start int) int {
	depth := 1
	for i := start; i < len(s); i++ {
		if i+1 < len(s) && s[i] == '$' && s[i+1] == '{' {
			depth++
			i++
		} else if s[i] == '}' {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func flattenMap(prefix string, m map[string]any, out map[string]any) {
	for k, v := range m {
		key := k
		if prefix != "" {
			key = prefix + "." + k
		}
		switch val := v.(type) {
		case map[string]any:
			flattenMap(key, val, out)
		default:
			out[key] = val
		}
	}
}

func getString(flat map[string]any, key string) string {
	v, ok := flat[key]
	if !ok || v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func splitTrim(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
