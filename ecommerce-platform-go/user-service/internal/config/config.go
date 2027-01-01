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
	AppName           = "user-service"
	DefaultProfile    = "dev"
	DefaultConfigURL  = "http://localhost:8888"
	DefaultServerPort = 8081
	DefaultEurekaURL  = "http://localhost:8761/eureka/"
	DefaultZipkinURL  = "http://localhost:9411/api/v2/spans"
	DefaultJWTIssuer  = "ecommerce"
	DefaultJWTExpMins = 60

	DefaultDBURL          = "jdbc:postgresql://localhost:5433/userdb"
	DefaultDBUser         = "userdb"
	DefaultDBPass         = "userdb"
	DefaultDBMaxPoolSize  = 10
	DefaultDBConnTimeout  = 3 * time.Second

	RetryMaxAttempts = 6
	RetryInitial     = 1 * time.Second
	RetryMultiplier  = 1.5
	RetryMaxInterval = 8 * time.Second
)

// Config holds the fully resolved runtime configuration for user-service.
type Config struct {
	AppName         string
	Profile         string
	ConfigServerURL string
	ServerPort      int
	EurekaURL       string
	ZipkinEndpoint  string
	DB              DBConfig
	JWT             JWTConfig
}

type DBConfig struct {
	URL            string
	Username       string
	Password       string
	MaxPoolSize    int
	ConnectTimeout time.Duration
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

// Validate enforces mandatory security and runtime invariants.
func (c *Config) Validate() error {
	secretBytes := []byte(c.JWT.Secret)
	if len(secretBytes) == 0 {
		return errors.New("app.jwt.secret is required and must not be empty")
	}
	if strings.Contains(c.JWT.Secret, "${") {
		return errors.New("app.jwt.secret contains an unresolved placeholder")
	}
	if len(secretBytes) < 32 {
		return fmt.Errorf("app.jwt.secret must be at least 32 bytes, got %d", len(secretBytes))
	}
	if strings.TrimSpace(c.JWT.Issuer) == "" {
		return errors.New("app.jwt.issuer must not be empty")
	}
	if c.JWT.ExpirationMinutes <= 0 {
		return fmt.Errorf("app.jwt.expiration-minutes must be positive, got %d", c.JWT.ExpirationMinutes)
	}
	if c.ServerPort <= 0 || c.ServerPort > 65535 {
		return fmt.Errorf("invalid server port: %d", c.ServerPort)
	}
	if strings.TrimSpace(c.DB.URL) == "" {
		return errors.New("spring.datasource.url must not be empty")
	}
	if c.DB.MaxPoolSize <= 0 {
		return fmt.Errorf("db max pool size must be positive, got %d", c.DB.MaxPoolSize)
	}
	return nil
}

// NormalizedDSN returns a pgx/libpq-compatible PostgreSQL URL with any optional `jdbc:`
// prefix stripped, credentials injected, and `connect_timeout` appended when absent.
func (c *Config) NormalizedDSN() (string, error) {
	return NormalizeDSN(c.DB.URL, c.DB.Username, c.DB.Password, c.DB.ConnectTimeout)
}

// NormalizeDSN strips an optional `jdbc:` prefix, injects username/password (overriding any
// existing userinfo when non-empty credentials are supplied), and appends connect_timeout if absent.
func NormalizeDSN(rawURL, username, password string, connTimeout time.Duration) (string, error) {
	s := strings.TrimSpace(rawURL)
	if s == "" {
		return "", errors.New("database URL is empty")
	}
	s = strings.TrimPrefix(s, "jdbc:")
	if strings.HasPrefix(s, "postgres://") || strings.HasPrefix(s, "postgresql://") {
		u, err := url.Parse(s)
		if err != nil {
			return "", fmt.Errorf("parse database URL: %w", err)
		}
		if username != "" || password != "" {
			u.User = url.UserPassword(username, password)
		}
		q := u.Query()
		if q.Get("connect_timeout") == "" {
			secs := int(connTimeout.Seconds())
			if secs <= 0 {
				secs = 3
			}
			q.Set("connect_timeout", strconv.Itoa(secs))
		}
		u.RawQuery = q.Encode()
		return u.String(), nil
	}
	return "", fmt.Errorf("unsupported database URL scheme: %q", rawURL)
}

// SafeEnv returns a redacted configuration summary suitable for GET /actuator/env.
func (c *Config) SafeEnv() map[string]any {
	redactedDSN := redactDSN(c.DB.URL)
	return map[string]any{
		"application":          c.AppName,
		"profile":              c.Profile,
		"configServerUrl":      c.ConfigServerURL,
		"serverPort":           c.ServerPort,
		"eurekaUrl":            c.EurekaURL,
		"zipkinEndpoint":       c.ZipkinEndpoint,
		"dbUrl":                redactedDSN,
		"dbUsername":           "[REDACTED]",
		"dbPassword":           "[REDACTED]",
		"dbMaxPoolSize":        c.DB.MaxPoolSize,
		"dbConnectTimeout":     c.DB.ConnectTimeout.String(),
		"jwtIssuer":            c.JWT.Issuer,
		"jwtExpirationMinutes": c.JWT.ExpirationMinutes,
		"jwtSecret":            "[REDACTED]",
		"jwtSecretLengthBytes": len([]byte(c.JWT.Secret)),
	}
}

func redactDSN(raw string) string {
	s := strings.TrimPrefix(strings.TrimSpace(raw), "jdbc:")
	u, err := url.Parse(s)
	if err != nil {
		return "[INVALID]"
	}
	if u.User != nil {
		u.User = url.UserPassword("[REDACTED]", "[REDACTED]")
	}
	return u.String()
}

// DefaultConfig returns a baseline Config with platform defaults (JWT secret must still be supplied).
func DefaultConfig() *Config {
	return &Config{
		AppName:         AppName,
		Profile:         DefaultProfile,
		ConfigServerURL: DefaultConfigURL,
		ServerPort:      DefaultServerPort,
		EurekaURL:       DefaultEurekaURL,
		ZipkinEndpoint:  DefaultZipkinURL,
		DB: DBConfig{
			URL:            DefaultDBURL,
			Username:       DefaultDBUser,
			Password:       DefaultDBPass,
			MaxPoolSize:    DefaultDBMaxPoolSize,
			ConnectTimeout: DefaultDBConnTimeout,
		},
		JWT: JWTConfig{
			Issuer:            DefaultJWTIssuer,
			ExpirationMinutes: DefaultJWTExpMins,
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
	endpoint := fmt.Sprintf("%s/%s/%s", strings.TrimRight(l.BaseURL, "/"), AppName, l.Profile)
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
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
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
			"url", endpoint,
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
	return nil, fmt.Errorf("config-server unreachable after %d attempts (%s): %w", maxAttempts, endpoint, lastErr)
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

	// Spring Cloud Config lists highest priority first, so apply propertySources in reverse.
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
		cfg.DB.URL = resolve(v)
	}
	if v := getString(flat, "spring.datasource.username"); v != "" {
		cfg.DB.Username = resolve(v)
	}
	if v := getString(flat, "spring.datasource.password"); v != "" {
		cfg.DB.Password = resolve(v)
	}
	if v := getString(flat, "spring.datasource.hikari.maximum-pool-size"); v != "" {
		if n, err := strconv.Atoi(resolve(v)); err == nil && n > 0 {
			cfg.DB.MaxPoolSize = n
		}
	}
	if v := getString(flat, "spring.datasource.hikari.connection-timeout"); v != "" {
		if ms, err := strconv.Atoi(resolve(v)); err == nil && ms > 0 {
			cfg.DB.ConnectTimeout = time.Duration(ms) * time.Millisecond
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

	// Explicit environment variable overrides (highest precedence).
	if v, ok := lookup("SERVER_PORT"); ok && strings.TrimSpace(v) != "" {
		if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			cfg.ServerPort = p
		}
	}
	if v, ok := lookup("DB_URL"); ok && strings.TrimSpace(v) != "" {
		cfg.DB.URL = strings.TrimSpace(v)
	}
	if v, ok := lookup("SPRING_DATASOURCE_USERNAME"); ok && strings.TrimSpace(v) != "" {
		cfg.DB.Username = strings.TrimSpace(v)
	}
	if v, ok := lookup("SPRING_DATASOURCE_PASSWORD"); ok && v != "" {
		cfg.DB.Password = v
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

	return cfg, nil
}

// ResolvePlaceholders expands `${VAR:default}` and `${VAR}` placeholders against env and props.
// Escaped Spring literals `$\{...}` are preserved as `${...}` without env lookup.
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

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
