package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	ServiceName = "discovery-server"

	defaultServerPort           = "8761"
	defaultHostname             = "localhost"
	defaultEvictionIntervalMs   = 5000
	defaultLeaseDurationSeconds = 30
	defaultZipkinEndpoint       = "http://localhost:9411/api/v2/spans"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	ServerPort           string
	Hostname             string
	EvictionInterval     time.Duration
	DefaultLeaseDuration time.Duration
	ZipkinEndpoint       string
}

// Load reads discovery-server configuration from the environment with local defaults.
func Load() Config {
	evictionMs := envInt("EVICTION_INTERVAL_MS", defaultEvictionIntervalMs)
	if evictionMs <= 0 {
		evictionMs = defaultEvictionIntervalMs
	}
	leaseSecs := envInt("LEASE_DURATION_SECONDS", defaultLeaseDurationSeconds)
	if leaseSecs <= 0 {
		leaseSecs = defaultLeaseDurationSeconds
	}
	return Config{
		ServerPort:           envString("SERVER_PORT", defaultServerPort),
		Hostname:             envString("EUREKA_HOSTNAME", defaultHostname),
		EvictionInterval:     time.Duration(evictionMs) * time.Millisecond,
		DefaultLeaseDuration: time.Duration(leaseSecs) * time.Second,
		ZipkinEndpoint:       envString("ZIPKIN_ENDPOINT", defaultZipkinEndpoint),
	}
}

func envString(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}
