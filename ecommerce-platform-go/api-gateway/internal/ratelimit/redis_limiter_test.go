package ratelimit

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestClientIP_IgnoresXForwardedFor(t *testing.T) {
	req := httptest.NewRequest("POST", "/api/auth/login", nil)
	req.RemoteAddr = "10.0.0.5:54321"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	if got := ClientIP(req); got != "10.0.0.5" {
		t.Fatalf("ClientIP = %q, want 10.0.0.5 (must ignore X-Forwarded-For)", got)
	}
}

func TestRedisLimiter_BurstAndLimit_LiveRedis(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{
		Addr:        "localhost:6379",
		DialTimeout: 500 * time.Millisecond,
		ReadTimeout: 500 * time.Millisecond,
	})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("live Redis not reachable on localhost:6379 (%v); skipping live Lua test", err)
	}

	testIP := fmt.Sprintf("198.51.100.%d", time.Now().UnixNano()%200+1)
	defer func() {
		prefix := "request_rate_limiter.{" + testIP + "}"
		_ = rdb.Del(context.Background(), prefix+".tokens", prefix+".timestamp").Err()
	}()

	limiter := NewRedisLimiter(rdb, 5, 10, 1, nil)

	// Simulate rotating X-Forwarded-For headers — bucket key uses RemoteAddr only.
	for i := 1; i <= 10; i++ {
		req := httptest.NewRequest("POST", "/api/auth/login", nil)
		req.RemoteAddr = testIP + ":40000"
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i))
		res, err := limiter.Allow(ctx, ClientIP(req))
		if err != nil {
			t.Fatalf("req %d redis error: %v", i, err)
		}
		if !res.Allowed {
			t.Fatalf("req %d should be allowed within burst of 10", i)
		}
	}

	// 11th request immediately after must be denied (429).
	req11 := httptest.NewRequest("POST", "/api/auth/login", nil)
	req11.RemoteAddr = testIP + ":40000"
	req11.Header.Set("X-Forwarded-For", "203.0.113.250")
	res11, err := limiter.Allow(ctx, ClientIP(req11))
	if err != nil {
		t.Fatalf("req 11 redis error: %v", err)
	}
	if res11.Allowed {
		t.Fatalf("req 11 should be rejected (burst=10 exhausted), got remaining=%d", res11.Remaining)
	}
}
