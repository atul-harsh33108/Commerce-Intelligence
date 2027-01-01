package ratelimit

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

const (
	HeaderRemaining       = "X-RateLimit-Remaining"
	HeaderReplenishRate   = "X-RateLimit-Replenish-Rate"
	HeaderBurstCapacity   = "X-RateLimit-Burst-Capacity"
	HeaderRequestedTokens = "X-RateLimit-Requested-Tokens"
)

// tokenBucketLua implements an atomic token-bucket rate limiter compatible with
// Spring Cloud Gateway's RequestRateLimiter semantics, using Redis server TIME
// for microsecond precision without clock skew across gateway replicas.
var tokenBucketLua = redis.NewScript(`
local tokens_key = KEYS[1]
local timestamp_key = KEYS[2]

local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local time_arr = redis.call("TIME")
local now = tonumber(time_arr[1]) + (tonumber(time_arr[2]) / 1000000.0)

local fill_time = capacity / rate
local ttl = math.max(1, math.ceil(fill_time * 2))

local last_tokens = tonumber(redis.call("get", tokens_key))
if last_tokens == nil then
  last_tokens = capacity
end

local last_refreshed = tonumber(redis.call("get", timestamp_key))
if last_refreshed == nil then
  last_refreshed = 0
end

local delta = math.max(0, now - last_refreshed)
local filled_tokens = math.min(capacity, last_tokens + (delta * rate))
local allowed = filled_tokens >= requested
local new_tokens = filled_tokens
local allowed_num = 0
if allowed then
  new_tokens = filled_tokens - requested
  allowed_num = 1
end

if ttl > 0 then
  redis.call("setex", tokens_key, ttl, tostring(new_tokens))
  redis.call("setex", timestamp_key, ttl, tostring(now))
end

return { allowed_num, math.floor(new_tokens) }
`)

// Result holds the decision and headers returned by a rate limiter evaluation.
type Result struct {
	Allowed         bool
	Remaining       int64
	ReplenishRate   int64
	BurstCapacity   int64
	RequestedTokens int64
}

// Limiter checks whether a request keyed by client identity may proceed.
type Limiter interface {
	Allow(ctx context.Context, key string) (Result, error)
}

// RedisLimiter runs the atomic token-bucket Lua script against Redis.
type RedisLimiter struct {
	client          redis.Scripter
	replenishRate   int64
	burstCapacity   int64
	requestedTokens int64
	logger          *slog.Logger
}

func NewRedisLimiter(client redis.Scripter, replenishRate, burstCapacity, requestedTokens int, logger *slog.Logger) *RedisLimiter {
	if logger == nil {
		logger = slog.Default()
	}
	if replenishRate <= 0 {
		replenishRate = 5
	}
	if burstCapacity <= 0 {
		burstCapacity = 10
	}
	if requestedTokens <= 0 {
		requestedTokens = 1
	}
	return &RedisLimiter{
		client:          client,
		replenishRate:   int64(replenishRate),
		burstCapacity:   int64(burstCapacity),
		requestedTokens: int64(requestedTokens),
		logger:          logger,
	}
}

func (l *RedisLimiter) Allow(ctx context.Context, key string) (Result, error) {
	if key == "" {
		key = "unknown"
	}
	prefix := "request_rate_limiter.{" + key + "}"
	keys := []string{prefix + ".tokens", prefix + ".timestamp"}

	res := Result{
		ReplenishRate:   l.replenishRate,
		BurstCapacity:   l.burstCapacity,
		RequestedTokens: l.requestedTokens,
	}

	raw, err := tokenBucketLua.Run(ctx, l.client, keys, l.replenishRate, l.burstCapacity, l.requestedTokens).Slice()
	if err != nil {
		l.logger.Error("redis rate limiter error; failing open", "key", key, "err", err)
		res.Allowed = true
		res.Remaining = l.burstCapacity
		return res, err
	}
	if len(raw) >= 2 {
		if allowedNum, ok := toInt64(raw[0]); ok {
			res.Allowed = allowedNum == 1
		}
		if rem, ok := toInt64(raw[1]); ok {
			res.Remaining = rem
		}
	}
	return res, nil
}

// WriteHeaders sets the standard Spring Cloud Gateway rate-limit response headers.
func WriteHeaders(w http.ResponseWriter, r Result) {
	w.Header().Set(HeaderRemaining, strconv.FormatInt(r.Remaining, 10))
	w.Header().Set(HeaderReplenishRate, strconv.FormatInt(r.ReplenishRate, 10))
	w.Header().Set(HeaderBurstCapacity, strconv.FormatInt(r.BurstCapacity, 10))
	w.Header().Set(HeaderRequestedTokens, strconv.FormatInt(r.RequestedTokens, 10))
}

// ClientIP extracts the peer IP directly from r.RemoteAddr, deliberately ignoring
// X-Forwarded-For so clients cannot spoof their rate-limit bucket key.
func ClientIP(r *http.Request) string {
	addr := strings.TrimSpace(r.RemoteAddr)
	if addr == "" {
		return "unknown"
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" {
		return "unknown"
	}
	return host
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}
