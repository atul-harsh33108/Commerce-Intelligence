package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	AppName                 = "search-service"
	DefaultProfile          = "dev"
	DefaultConfigURL        = "http://localhost:8888"
	DefaultServerPort       = 8086
	DefaultEurekaURL        = "http://localhost:8761/eureka/"
	DefaultZipkinURL        = "http://localhost:9411/api/v2/spans"
	DefaultJWTIssuer        = "ecommerce"
	DefaultElasticsearchURI = "http://localhost:9200"
	DefaultESConnTimeout    = 2 * time.Second
	DefaultESSocketTimeout  = 5 * time.Second
	DefaultIndexName        = "products"
	DefaultFacetSize        = 25
	DefaultKafkaBrokers     = "localhost:9092"
	DefaultProductTopic     = "ecommerce.product.updated"
	DefaultConsumerGroup    = "search-service"

	RetryMaxAttempts = 6
	RetryInitial     = 1 * time.Second
	RetryMultiplier  = 1.5
	RetryMaxInterval = 8 * time.Second
)

// Config holds the fully resolved runtime configuration for search-service.
type Config struct {
	AppName         string
	Profile         string
	ConfigServerURL string
	ServerPort      int
	EurekaURL       string
	ZipkinEndpoint  string
	JWT             JWTConfig
	Elasticsearch   ElasticsearchConfig
	Search          SearchConfig
	Kafka           KafkaConfig
}

type JWTConfig struct {
	Secret            string
	Issuer            string
	ExpirationMinutes int
}

type ElasticsearchConfig struct {
	URIs          []string
	ConnTimeout   time.Duration
	SocketTimeout time.Duration
}

type SearchConfig struct {
	IndexName            string
	FacetSize            int
	RecreateIndexOnStart bool
}

type KafkaConfig struct {
	BootstrapServers []string
	ProductUpdated   string
	ConsumerGroup    string
}

// DLTTopic returns the dead-letter topic name for the configured product-updated topic and group.
func (k KafkaConfig) DLTTopic() string {
	return k.ProductUpdated + "." + k.ConsumerGroup + ".DLT"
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

// NewManager creates a Manager with an initial config and optional reload Loader.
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

// Get returns the current Config snapshot.
func (m *Manager) Get() *Config {
	return m.cur.Load()
}

// Refresh reloads configuration via the configured Loader and swaps it atomically.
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

// Validate checks mandatory invariants before serving traffic.
func (c *Config) Validate() error {
	if len([]byte(c.JWT.Secret)) < 32 {
		return fmt.Errorf("app.jwt.secret must be at least 32 bytes, got %d", len([]byte(c.JWT.Secret)))
	}
	if c.JWT.Issuer == "" {
		return errors.New("app.jwt.issuer must not be empty")
	}
	if c.ServerPort <= 0 || c.ServerPort > 65535 {
		return fmt.Errorf("invalid server port: %d", c.ServerPort)
	}
	if len(c.Elasticsearch.URIs) == 0 {
		return errors.New("spring.elasticsearch.uris must not be empty")
	}
	if c.Search.IndexName == "" {
		return errors.New("search index name must not be empty")
	}
	if c.Search.FacetSize <= 0 {
		return fmt.Errorf("app.search.facet-size must be positive, got %d", c.Search.FacetSize)
	}
	if len(c.Kafka.BootstrapServers) == 0 {
		return errors.New("spring.kafka.bootstrap-servers must not be empty")
	}
	if c.Kafka.ProductUpdated == "" {
		return errors.New("app.kafka.topics.product-updated must not be empty")
	}
	if c.Kafka.ConsumerGroup == "" {
		return errors.New("app.kafka.groups.search must not be empty")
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
		"jwtIssuer":            c.JWT.Issuer,
		"jwtSecret":            "[REDACTED]",
		"jwtSecretLengthBytes": len([]byte(c.JWT.Secret)),
		"elasticsearchUris":    c.Elasticsearch.URIs,
		"esConnTimeout":        c.Elasticsearch.ConnTimeout.String(),
		"esSocketTimeout":      c.Elasticsearch.SocketTimeout.String(),
		"indexName":            c.Search.IndexName,
		"facetSize":            c.Search.FacetSize,
		"recreateIndexOnStart": c.Search.RecreateIndexOnStart,
		"kafkaBrokers":         c.Kafka.BootstrapServers,
		"productUpdatedTopic":  c.Kafka.ProductUpdated,
		"consumerGroup":        c.Kafka.ConsumerGroup,
		"dltTopic":             c.Kafka.DLTTopic(),
	}
}

// DefaultConfig returns baseline Config defaults (JWT secret must still be provided).
func DefaultConfig() *Config {
	return &Config{
		AppName:         AppName,
		Profile:         DefaultProfile,
		ConfigServerURL: DefaultConfigURL,
		ServerPort:      DefaultServerPort,
		EurekaURL:       DefaultEurekaURL,
		ZipkinEndpoint:  DefaultZipkinURL,
		JWT: JWTConfig{
			Issuer:            DefaultJWTIssuer,
			ExpirationMinutes: 60,
		},
		Elasticsearch: ElasticsearchConfig{
			URIs:          []string{DefaultElasticsearchURI},
			ConnTimeout:   DefaultESConnTimeout,
			SocketTimeout: DefaultESSocketTimeout,
		},
		Search: SearchConfig{
			IndexName:            DefaultIndexName,
			FacetSize:            DefaultFacetSize,
			RecreateIndexOnStart: false,
		},
		Kafka: KafkaConfig{
			BootstrapServers: []string{DefaultKafkaBrokers},
			ProductUpdated:   DefaultProductTopic,
			ConsumerGroup:    DefaultConsumerGroup,
		},
	}
}

// ConfigServerLoader fetches config from config-server with fail-fast exponential retry.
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

// NewConfigServerLoader constructs a loader reading CONFIG_SERVER_URL and SPRING_PROFILES_ACTIVE.
func NewConfigServerLoader(logger *slog.Logger) *ConfigServerLoader {
	if logger == nil {
		logger = slog.Default()
	}
	return &ConfigServerLoader{
		BaseURL:     strings.TrimRight(envOrDefault("CONFIG_SERVER_URL", DefaultConfigURL), "/"),
		Profile:     envOrDefault("SPRING_PROFILES_ACTIVE", DefaultProfile),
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

// Load retrieves and parses configuration from config-server with retry.
func (l *ConfigServerLoader) Load(ctx context.Context) (*Config, error) {
	url := fmt.Sprintf("%s/%s/%s", strings.TrimRight(l.BaseURL, "/"), AppName, l.Profile)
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
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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
			"url", url,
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
	return nil, fmt.Errorf("config-server unreachable after %d attempts (%s): %w", maxAttempts, url, lastErr)
}

// ParseConfigServerPayload parses either the `merged` nested map or `propertySources`
// returned by config-server, resolves `${VAR:default}` placeholders, and applies env overrides.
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
	if v := getString(flat, "app.jwt.secret"); v != "" {
		cfg.JWT.Secret = resolve(v)
	}
	if v := getString(flat, "app.jwt.issuer"); v != "" {
		cfg.JWT.Issuer = resolve(v)
	}
	if v := getString(flat, "app.jwt.expiration-minutes"); v != "" {
		if m, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.JWT.ExpirationMinutes = m
		}
	}
	if uris := getStringSlice(flat, "spring.elasticsearch.uris", resolve); len(uris) > 0 {
		var expanded []string
		for _, u := range uris {
			expanded = append(expanded, splitTrim(u)...)
		}
		if len(expanded) > 0 {
			cfg.Elasticsearch.URIs = expanded
		}
	}
	if v := getString(flat, "spring.elasticsearch.connection-timeout"); v != "" {
		if d, err := parseDuration(resolve(v)); err == nil && d > 0 {
			cfg.Elasticsearch.ConnTimeout = d
		}
	}
	if v := getString(flat, "spring.elasticsearch.socket-timeout"); v != "" {
		if d, err := parseDuration(resolve(v)); err == nil && d > 0 {
			cfg.Elasticsearch.SocketTimeout = d
		}
	}
	if v := getString(flat, "app.search.facet-size"); v != "" {
		if n, err := strconv.Atoi(resolve(v)); err == nil && n > 0 {
			cfg.Search.FacetSize = n
		}
	}
	if v := getString(flat, "app.search.recreate-index-on-start"); v != "" {
		if b, err := strconv.ParseBool(resolve(v)); err == nil {
			cfg.Search.RecreateIndexOnStart = b
		}
	}
	if v := getString(flat, "spring.kafka.bootstrap-servers"); v != "" {
		if brokers := splitTrim(resolve(v)); len(brokers) > 0 {
			cfg.Kafka.BootstrapServers = brokers
		}
	}
	if v := getString(flat, "app.kafka.topics.product-updated"); v != "" {
		cfg.Kafka.ProductUpdated = resolve(v)
	}
	if v := getString(flat, "app.kafka.groups.search"); v != "" {
		cfg.Kafka.ConsumerGroup = resolve(v)
	}

	// Explicit environment variable overrides (highest precedence).
	if v, ok := lookup("SERVER_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.ServerPort = p
		}
	}
	if v, ok := lookup("ELASTICSEARCH_URIS"); ok && strings.TrimSpace(v) != "" {
		if uris := splitTrim(v); len(uris) > 0 {
			cfg.Elasticsearch.URIs = uris
		}
	}
	if v, ok := lookup("KAFKA_BOOTSTRAP_SERVERS"); ok && strings.TrimSpace(v) != "" {
		if brokers := splitTrim(v); len(brokers) > 0 {
			cfg.Kafka.BootstrapServers = brokers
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
	if v, ok := lookup("RECREATE_INDEX_ON_START"); ok && strings.TrimSpace(v) != "" {
		if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			cfg.Search.RecreateIndexOnStart = b
		}
	}

	return cfg, nil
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
				replacement = def
				found = true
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
		if sub, ok := v.(map[string]any); ok {
			flattenMap(key, sub, out)
		} else {
			out[key] = v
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

func getStringSlice(flat map[string]any, key string, resolve func(string) string) []string {
	raw, ok := flat[key]
	if !ok || raw == nil {
		return nil
	}
	switch arr := raw.(type) {
	case []any:
		res := make([]string, 0, len(arr))
		for _, item := range arr {
			if s := strings.TrimSpace(resolve(fmt.Sprint(item))); s != "" {
				res = append(res, s)
			}
		}
		return res
	case []string:
		res := make([]string, 0, len(arr))
		for _, item := range arr {
			if s := strings.TrimSpace(resolve(item)); s != "" {
				res = append(res, s)
			}
		}
		return res
	default:
		if s := strings.TrimSpace(resolve(fmt.Sprint(raw))); s != "" {
			return []string{s}
		}
		return nil
	}
}

func parseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty duration")
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	// Support simple ISO-8601 seconds durations like PT2S / PT0.5S.
	if strings.HasPrefix(strings.ToUpper(s), "PT") {
		goDur := strings.ToLower(s[2:])
		if d, err := time.ParseDuration(goDur); err == nil {
			return d, nil
		}
	}
	// Support bare integer milliseconds.
	if ms, err := strconv.Atoi(s); err == nil {
		return time.Duration(ms) * time.Millisecond, nil
	}
	return 0, fmt.Errorf("invalid duration: %q", raw)
}

func splitTrim(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func envOrDefault(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}
