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
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	AppName              = "api-gateway"
	DefaultProfile       = "dev"
	DefaultConfigURL     = "http://localhost:8888"
	DefaultServerPort    = 8080
	DefaultMgmtPort      = 9090
	DefaultEurekaURL     = "http://localhost:8761/eureka/"
	DefaultAgentURL      = "http://localhost:8000"
	DefaultZipkinURL     = "http://localhost:9411/api/v2/spans"
	DefaultRedisHost     = "localhost"
	DefaultRedisPort     = 6379
	DefaultRedisTimeout  = 500 * time.Millisecond
	DefaultJWTIssuer     = "ecommerce"
	DefaultCORSOrigins   = "http://localhost:3000,http://localhost:5173,http://localhost:4173"
	DefaultConnectTO     = 2 * time.Second
	DefaultResponseTO    = 10 * time.Second
	DefaultAnalyticsTO   = 120 * time.Second
	DefaultMaxLifeTime   = 10 * time.Second
	DefaultMaxIdleTime   = 5 * time.Second
	DefaultReplenishRate = 5
	DefaultBurstCapacity = 10
	DefaultReqTokens     = 1

	RetryMaxAttempts = 6
	RetryInitial     = 1 * time.Second
	RetryMultiplier  = 1.5
	RetryMaxInterval = 8 * time.Second
)

// Config holds the fully resolved runtime configuration for api-gateway.
type Config struct {
	AppName         string
	Profile         string
	ConfigServerURL string
	ServerPort      int
	ManagementPort  int
	EurekaURL       string
	AgentURL        string
	ZipkinEndpoint  string
	Redis           RedisConfig
	JWT             JWTConfig
	CORS            CORSConfig
	HTTPClient      HTTPClientConfig
	RateLimit       RateLimitConfig
	Routes          []RouteConfig
}

type RedisConfig struct {
	Host    string
	Port    int
	Timeout time.Duration
}

func (r RedisConfig) Addr() string {
	return fmt.Sprintf("%s:%d", r.Host, r.Port)
}

type JWTConfig struct {
	Secret            string
	Issuer            string
	ExpirationMinutes int
}

type CORSConfig struct {
	AllowedOrigins   []string
	AllowedMethods   []string
	AllowedHeaders   []string
	ExposedHeaders   []string
	AllowCredentials bool
	MaxAge           int
}

type HTTPClientConfig struct {
	ConnectTimeout  time.Duration
	ResponseTimeout time.Duration
	MaxLifeTime     time.Duration
	MaxIdleTime     time.Duration
}

type RateLimitConfig struct {
	ReplenishRate   int
	BurstCapacity   int
	RequestedTokens int
}

type FilterConfig struct {
	Name string            `json:"name"`
	Args map[string]string `json:"args,omitempty"`
}

type RouteConfig struct {
	ID         string            `json:"id"`
	URI        string            `json:"uri"`
	Predicates []string          `json:"predicates"`
	Filters    []FilterConfig    `json:"filters"`
	Metadata   map[string]string `json:"metadata"`
}

// Loader fetches a Config (from config-server or injected test stub).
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

// Validate checks mandatory security invariants.
func (c *Config) Validate() error {
	if len([]byte(c.JWT.Secret)) == 0 {
		return errors.New("app.jwt.secret is required and must not be empty")
	}
	if len([]byte(c.JWT.Secret)) < 32 {
		return fmt.Errorf("app.jwt.secret must be at least 32 bytes, got %d", len([]byte(c.JWT.Secret)))
	}
	if c.JWT.Issuer == "" {
		return errors.New("app.jwt.issuer must not be empty")
	}
	if c.ServerPort <= 0 || c.ServerPort > 65535 {
		return fmt.Errorf("invalid server port: %d", c.ServerPort)
	}
	if c.ManagementPort <= 0 || c.ManagementPort > 65535 {
		return fmt.Errorf("invalid management port: %d", c.ManagementPort)
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one gateway route must be configured")
	}
	return nil
}

// SafeEnv returns a redacted configuration summary suitable for /actuator/env.
// It never exposes the raw JWT secret.
func (c *Config) SafeEnv() map[string]any {
	return map[string]any{
		"application":          c.AppName,
		"profile":              c.Profile,
		"configServerUrl":      c.ConfigServerURL,
		"serverPort":           c.ServerPort,
		"managementPort":       c.ManagementPort,
		"eurekaUrl":            c.EurekaURL,
		"agentUrl":             c.AgentURL,
		"zipkinEndpoint":       c.ZipkinEndpoint,
		"redisHost":            c.Redis.Host,
		"redisPort":            c.Redis.Port,
		"redisTimeout":         c.Redis.Timeout.String(),
		"jwtIssuer":            c.JWT.Issuer,
		"jwtSecret":            "[REDACTED]",
		"jwtSecretLengthBytes": len([]byte(c.JWT.Secret)),
		"corsAllowedOrigins":   c.CORS.AllowedOrigins,
		"corsAllowedMethods":   c.CORS.AllowedMethods,
		"corsAllowedHeaders":   c.CORS.AllowedHeaders,
		"corsExposedHeaders":   c.CORS.ExposedHeaders,
		"corsAllowCredentials": c.CORS.AllowCredentials,
		"corsMaxAge":           c.CORS.MaxAge,
		"connectTimeout":       c.HTTPClient.ConnectTimeout.String(),
		"responseTimeout":      c.HTTPClient.ResponseTimeout.String(),
		"rateLimitReplenish":   c.RateLimit.ReplenishRate,
		"rateLimitBurst":       c.RateLimit.BurstCapacity,
		"routeCount":           len(c.Routes),
	}
}

// DefaultConfig returns a baseline Config with platform defaults (JWT secret must still be supplied).
func DefaultConfig() *Config {
	return &Config{
		AppName:         AppName,
		Profile:         DefaultProfile,
		ConfigServerURL: DefaultConfigURL,
		ServerPort:      DefaultServerPort,
		ManagementPort:  DefaultMgmtPort,
		EurekaURL:       DefaultEurekaURL,
		AgentURL:        DefaultAgentURL,
		ZipkinEndpoint:  DefaultZipkinURL,
		Redis: RedisConfig{
			Host:    DefaultRedisHost,
			Port:    DefaultRedisPort,
			Timeout: DefaultRedisTimeout,
		},
		JWT: JWTConfig{
			Issuer:            DefaultJWTIssuer,
			ExpirationMinutes: 60,
		},
		CORS: CORSConfig{
			AllowedOrigins:   splitTrim(DefaultCORSOrigins),
			AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
			AllowedHeaders:   []string{"Authorization", "Content-Type", "Accept", "X-Idempotency-Key"},
			ExposedHeaders:   []string{"Content-Type"},
			AllowCredentials: false,
			MaxAge:           3600,
		},
		HTTPClient: HTTPClientConfig{
			ConnectTimeout:  DefaultConnectTO,
			ResponseTimeout: DefaultResponseTO,
			MaxLifeTime:     DefaultMaxLifeTime,
			MaxIdleTime:     DefaultMaxIdleTime,
		},
		RateLimit: RateLimitConfig{
			ReplenishRate:   DefaultReplenishRate,
			BurstCapacity:   DefaultBurstCapacity,
			RequestedTokens: DefaultReqTokens,
		},
		Routes: DefaultRoutes(DefaultAgentURL),
	}
}

// DefaultRoutes returns the authoritative 8 gateway routes in exact evaluation order.
func DefaultRoutes(agentURL string) []RouteConfig {
	return []RouteConfig{
		{
			ID:         "user-service",
			URI:        "lb://user-service",
			Predicates: []string{"Path=/api/auth/**,/api/users/**"},
			Filters: []FilterConfig{
				{
					Name: "RequestRateLimiter",
					Args: map[string]string{
						"redis-rate-limiter.replenishRate":   "5",
						"redis-rate-limiter.burstCapacity":   "10",
						"redis-rate-limiter.requestedTokens": "1",
					},
				},
			},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "catalog-service",
			URI:        "lb://catalog-service",
			Predicates: []string{"Path=/api/products/**,/api/categories/**"},
			Filters:    []FilterConfig{},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "inventory-service",
			URI:        "lb://inventory-service",
			Predicates: []string{"Path=/api/inventory/**"},
			Filters:    []FilterConfig{},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "order-service",
			URI:        "lb://order-service",
			Predicates: []string{"Path=/api/orders/**,/api/carts/**"},
			Filters:    []FilterConfig{},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "payment-service",
			URI:        "lb://payment-service",
			Predicates: []string{"Path=/api/payments/**"},
			Filters:    []FilterConfig{},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "search-service",
			URI:        "lb://search-service",
			Predicates: []string{"Path=/api/search/**"},
			Filters:    []FilterConfig{},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "analytics-agent-health",
			URI:        agentURL,
			Predicates: []string{"Path=/api/analytics/health"},
			Filters: []FilterConfig{
				{Name: "SetPath", Args: map[string]string{"template": "/health"}},
			},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "10000",
			},
		},
		{
			ID:         "analytics-agent",
			URI:        agentURL,
			Predicates: []string{"Path=/api/analytics/**"},
			Filters: []FilterConfig{
				{Name: "RewritePath", Args: map[string]string{"regexp": "/api/analytics/(?<segment>.*)", "replacement": "/api/${segment}"}},
				{Name: "RemoveResponseHeader", Args: map[string]string{"name": "Content-Length"}},
			},
			Metadata: map[string]string{
				"connect-timeout":  "2000",
				"response-timeout": "120000",
			},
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

// NewConfigServerLoader constructs a loader reading CONFIG_SERVER_URL and SPRING_PROFILES_ACTIVE.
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

	// Flatten propertySources (lowest priority last in Spring Cloud Config, so apply reverse).
	flat := make(map[string]any)
	for i := len(payload.PropertySources) - 1; i >= 0; i-- {
		for k, v := range payload.PropertySources[i].Source {
			flat[k] = v
		}
	}
	// Flatten merged on top when present (merged is authoritative in the Go config-server).
	if payload.Merged != nil {
		flattenMap("", payload.Merged, flat)
	}

	// First pass: resolve internal ${...} placeholders against env, then property keys.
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
	if v := getString(flat, "management.server.port"); v != "" {
		if p, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.ManagementPort = p
		}
	}
	if v := getString(flat, "eureka.client.service-url.defaultZone"); v != "" {
		cfg.EurekaURL = resolve(v)
	}
	if v := getString(flat, "app.services.agent.url"); v != "" {
		cfg.AgentURL = resolve(v)
	}
	if v := getString(flat, "management.zipkin.tracing.endpoint"); v != "" {
		cfg.ZipkinEndpoint = resolve(v)
	}
	if v := getString(flat, "spring.data.redis.host"); v != "" {
		cfg.Redis.Host = resolve(v)
	}
	if v := getString(flat, "spring.data.redis.port"); v != "" {
		if p, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.Redis.Port = p
		}
	}
	if v := getString(flat, "spring.data.redis.timeout"); v != "" {
		if d, err := time.ParseDuration(resolve(v)); err == nil {
			cfg.Redis.Timeout = d
		}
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

	const corsBase = "spring.cloud.gateway.server.webflux.globalcors.cors-configurations.[/**]"
	if origins := getStringSlice(flat, payload.Merged, corsBase+".allowed-origins", resolve); len(origins) > 0 {
		// Handle single comma-separated string bound from ${CORS_ALLOWED_ORIGINS:...}
		var expanded []string
		for _, o := range origins {
			expanded = append(expanded, splitTrim(o)...)
		}
		if len(expanded) > 0 {
			cfg.CORS.AllowedOrigins = expanded
		}
	}
	if methods := getStringSlice(flat, payload.Merged, corsBase+".allowed-methods", resolve); len(methods) > 0 {
		cfg.CORS.AllowedMethods = methods
	}
	if headers := getStringSlice(flat, payload.Merged, corsBase+".allowed-headers", resolve); len(headers) > 0 {
		cfg.CORS.AllowedHeaders = headers
	}
	if exposed := getStringSlice(flat, payload.Merged, corsBase+".exposed-headers", resolve); len(exposed) > 0 {
		cfg.CORS.ExposedHeaders = exposed
	}
	if v := getString(flat, corsBase+".allow-credentials"); v != "" {
		if b, err := strconv.ParseBool(resolve(v)); err == nil {
			cfg.CORS.AllowCredentials = b
		}
	}
	if v := getString(flat, corsBase+".max-age"); v != "" {
		if n, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.CORS.MaxAge = n
		}
	}

	const httpBase = "spring.cloud.gateway.server.webflux.httpclient"
	if v := getString(flat, httpBase+".connect-timeout"); v != "" {
		if ms, err := strconv.Atoi(resolve(v)); err == nil {
			cfg.HTTPClient.ConnectTimeout = time.Duration(ms) * time.Millisecond
		}
	}
	if v := getString(flat, httpBase+".response-timeout"); v != "" {
		if d, err := time.ParseDuration(resolve(v)); err == nil {
			cfg.HTTPClient.ResponseTimeout = d
		}
	}
	if v := getString(flat, httpBase+".pool.max-life-time"); v != "" {
		if d, err := time.ParseDuration(resolve(v)); err == nil {
			cfg.HTTPClient.MaxLifeTime = d
		}
	}
	if v := getString(flat, httpBase+".pool.max-idle-time"); v != "" {
		if d, err := time.ParseDuration(resolve(v)); err == nil {
			cfg.HTTPClient.MaxIdleTime = d
		}
	}

	// Explicit environment variable overrides (highest precedence).
	if v, ok := lookup("AGENT_URL"); ok && strings.TrimSpace(v) != "" {
		cfg.AgentURL = strings.TrimSpace(v)
	}
	if v, ok := lookup("REDIS_HOST"); ok && strings.TrimSpace(v) != "" {
		cfg.Redis.Host = strings.TrimSpace(v)
	}
	if v, ok := lookup("REDIS_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.Redis.Port = p
		}
	}
	if v, ok := lookup("EUREKA_URL"); ok && strings.TrimSpace(v) != "" {
		cfg.EurekaURL = strings.TrimSpace(v)
	}
	if v, ok := lookup("CORS_ALLOWED_ORIGINS"); ok && strings.TrimSpace(v) != "" {
		cfg.CORS.AllowedOrigins = splitTrim(v)
	}
	if v, ok := lookup("JWT_SECRET"); ok && v != "" {
		cfg.JWT.Secret = v
	}
	if v, ok := lookup("ZIPKIN_ENDPOINT"); ok && strings.TrimSpace(v) != "" {
		cfg.ZipkinEndpoint = strings.TrimSpace(v)
	}
	if v, ok := lookup("SERVER_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.ServerPort = p
		}
	}
	if v, ok := lookup("MANAGEMENT_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.ManagementPort = p
		}
	}

	// Parse routes from merged/flat, or build defaults with resolved AgentURL.
	routes := parseRoutes(payload.Merged, flat, resolve)
	if len(routes) > 0 {
		// Ensure AGENT_URL env override propagates into non-lb analytics routes.
		for i := range routes {
			if strings.HasPrefix(routes[i].ID, "analytics-agent") {
				routes[i].URI = cfg.AgentURL
			}
		}
		cfg.Routes = routes
	} else {
		cfg.Routes = DefaultRoutes(cfg.AgentURL)
	}

	// Extract rate limiter parameters from user-service route if declared.
	for _, rt := range cfg.Routes {
		for _, f := range rt.Filters {
			if f.Name == "RequestRateLimiter" {
				if v := f.Args["redis-rate-limiter.replenishRate"]; v != "" {
					if n, err := strconv.Atoi(v); err == nil && n > 0 {
						cfg.RateLimit.ReplenishRate = n
					}
				}
				if v := f.Args["redis-rate-limiter.burstCapacity"]; v != "" {
					if n, err := strconv.Atoi(v); err == nil && n > 0 {
						cfg.RateLimit.BurstCapacity = n
					}
				}
				if v := f.Args["redis-rate-limiter.requestedTokens"]; v != "" {
					if n, err := strconv.Atoi(v); err == nil && n > 0 {
						cfg.RateLimit.RequestedTokens = n
					}
				}
			}
		}
	}

	return cfg, nil
}

// ResolvePlaceholders expands `${VAR:default}` and `${VAR}` placeholders against env and props.
// Escaped Spring literals `$\{...}` are preserved as `${...}` without env lookup.
func ResolvePlaceholders(s string, lookup func(string) (string, bool), props map[string]any) string {
	const sentinel = "\x00ESC_OPEN_BRACE\x00"
	s = strings.ReplaceAll(s, `$\{`, sentinel)

	for iter := 0; iter < 6; iter++ {
		idx := strings.Index(s, "${")
		if idx < 0 {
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
			if !found {
				if hasDef {
					replacement = def
					found = true
				}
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

func getStringSlice(flat map[string]any, merged map[string]any, key string, resolve func(string) string) []string {
	// Check nested/slice value directly first.
	if raw, ok := flat[key]; ok && raw != nil {
		switch arr := raw.(type) {
		case []any:
			res := make([]string, 0, len(arr))
			for _, item := range arr {
				s := resolve(fmt.Sprint(item))
				if s != "" {
					res = append(res, s)
				}
			}
			return res
		case []string:
			res := make([]string, 0, len(arr))
			for _, item := range arr {
				s := resolve(item)
				if s != "" {
					res = append(res, s)
				}
			}
			return res
		case string:
			return splitTrim(resolve(arr))
		}
	}
	// Check indexed keys key[0], key[1], ...
	var res []string
	for i := 0; ; i++ {
		k := fmt.Sprintf("%s[%d]", key, i)
		v, ok := flat[k]
		if !ok {
			break
		}
		s := resolve(fmt.Sprint(v))
		if s != "" {
			res = append(res, s)
		}
	}
	return res
}

func parseRoutes(merged map[string]any, flat map[string]any, resolve func(string) string) []RouteConfig {
	// 1. Prefer structured slice from merged map.
	if merged != nil {
		if raw := lookupNested(merged, "spring", "cloud", "gateway", "server", "webflux", "routes"); raw != nil {
			if list, ok := raw.([]any); ok && len(list) > 0 {
				var routes []RouteConfig
				for _, entry := range list {
					m, ok := entry.(map[string]any)
					if !ok {
						continue
					}
					routes = append(routes, parseRouteMap(m, resolve))
				}
				if len(routes) > 0 {
					return routes
				}
			}
		}
	}

	// 2. Fallback: indexed flat keys `spring.cloud.gateway.server.webflux.routes[0].id`.
	const prefix = "spring.cloud.gateway.server.webflux.routes["
	idxSet := map[int]bool{}
	re := regexp.MustCompile(`^spring\.cloud\.gateway\.server\.webflux\.routes\[(\d+)\]\.`)
	for k := range flat {
		if strings.HasPrefix(k, prefix) {
			if m := re.FindStringSubmatch(k); m != nil {
				if idx, err := strconv.Atoi(m[1]); err == nil {
					idxSet[idx] = true
				}
			}
		}
	}
	if len(idxSet) == 0 {
		return nil
	}
	indices := make([]int, 0, len(idxSet))
	for i := range idxSet {
		indices = append(indices, i)
	}
	sort.Ints(indices)

	routes := make([]RouteConfig, 0, len(indices))
	for _, i := range indices {
		base := fmt.Sprintf("spring.cloud.gateway.server.webflux.routes[%d]", i)
		rt := RouteConfig{
			ID:       resolve(getString(flat, base+".id")),
			URI:      resolve(getString(flat, base+".uri")),
			Metadata: map[string]string{},
			Filters:  []FilterConfig{},
		}
		for p := 0; ; p++ {
			pv := getString(flat, fmt.Sprintf("%s.predicates[%d]", base, p))
			if pv == "" {
				break
			}
			rt.Predicates = append(rt.Predicates, resolve(pv))
		}
		for f := 0; ; f++ {
			fBase := fmt.Sprintf("%s.filters[%d]", base, f)
			if fv := getString(flat, fBase); fv != "" {
				rt.Filters = append(rt.Filters, parseFilterString(resolve(fv)))
				continue
			}
			if name := getString(flat, fBase+".name"); name != "" {
				args := map[string]string{}
				argPrefix := fBase + ".args."
				for k, v := range flat {
					if strings.HasPrefix(k, argPrefix) {
						args[strings.TrimPrefix(k, argPrefix)] = resolve(fmt.Sprint(v))
					}
				}
				rt.Filters = append(rt.Filters, FilterConfig{Name: resolve(name), Args: args})
				continue
			}
			break
		}
		metaPrefix := base + ".metadata."
		for k, v := range flat {
			if strings.HasPrefix(k, metaPrefix) {
				rt.Metadata[strings.TrimPrefix(k, metaPrefix)] = resolve(fmt.Sprint(v))
			}
		}
		routes = append(routes, rt)
	}
	return routes
}

func parseRouteMap(m map[string]any, resolve func(string) string) RouteConfig {
	rt := RouteConfig{
		ID:       resolve(fmt.Sprint(m["id"])),
		URI:      resolve(fmt.Sprint(m["uri"])),
		Metadata: map[string]string{},
		Filters:  []FilterConfig{},
	}
	if preds, ok := m["predicates"].([]any); ok {
		for _, p := range preds {
			rt.Predicates = append(rt.Predicates, resolve(fmt.Sprint(p)))
		}
	}
	if filters, ok := m["filters"].([]any); ok {
		for _, f := range filters {
			switch fv := f.(type) {
			case string:
				rt.Filters = append(rt.Filters, parseFilterString(resolve(fv)))
			case map[string]any:
				fc := FilterConfig{
					Name: resolve(fmt.Sprint(fv["name"])),
					Args: map[string]string{},
				}
				if args, ok := fv["args"].(map[string]any); ok {
					for ak, av := range args {
						fc.Args[ak] = resolve(fmt.Sprint(av))
					}
				}
				rt.Filters = append(rt.Filters, fc)
			}
		}
	}
	if meta, ok := m["metadata"].(map[string]any); ok {
		for mk, mv := range meta {
			rt.Metadata[mk] = resolve(fmt.Sprint(mv))
		}
	}
	return rt
}

func parseFilterString(s string) FilterConfig {
	name, val, hasVal := strings.Cut(s, "=")
	name = strings.TrimSpace(name)
	val = strings.TrimSpace(val)
	if !hasVal {
		return FilterConfig{Name: name, Args: map[string]string{}}
	}
	switch name {
	case "SetPath":
		return FilterConfig{Name: name, Args: map[string]string{"template": val}}
	case "RemoveResponseHeader":
		return FilterConfig{Name: name, Args: map[string]string{"name": val}}
	case "RewritePath":
		rePart, replPart, ok := strings.Cut(val, ",")
		args := map[string]string{"regexp": strings.TrimSpace(rePart)}
		if ok {
			args["replacement"] = strings.TrimSpace(replPart)
		}
		return FilterConfig{Name: name, Args: args}
	default:
		return FilterConfig{Name: name, Args: map[string]string{"value": val}}
	}
}

func lookupNested(m map[string]any, keys ...string) any {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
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
