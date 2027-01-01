package cache

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"
)

type spyMetrics struct {
	mu     sync.Mutex
	counts map[string]int
}

func (s *spyMetrics) RecordCacheGet(cacheName, result string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts = map[string]int{}
	}
	s.counts[cacheName+":"+result]++
}

func TestRedisCacheLive(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 1 * time.Second,
		ReadTimeout: 1 * time.Second,
	})
	defer client.Close()

	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not available at %s: %v", addr, err)
	}

	const testID int64 = 987654321
	const testKey = "testcachekey987654"
	t.Cleanup(func() {
		_ = client.Del(ctx, ProductIDKey(testID), ProductKeyCacheKey(testKey)).Err()
	})

	metrics := &spyMetrics{}
	c := NewRedisCache(client, 2*time.Minute, 2*time.Minute, metrics, slog.Default())

	// Miss initially.
	if _, ok := c.GetProductByID(ctx, testID); ok {
		t.Fatal("expected cache miss")
	}

	cat := "health_beauty"
	price := decimal.RequireFromString("59.90")
	p := dto.ProductResponse{
		ID:         testID,
		ProductKey: testKey,
		Name:       "health_beauty #test",
		Category:   &cat,
		Price:      &price,
		Active:     true,
	}
	c.SetProductByID(ctx, testID, p)
	c.SetProductByKey(ctx, testKey, p)

	// Verify exact catalog:: key format and plain JSON numeric price.
	raw, err := client.Get(ctx, "catalog::product:id::987654321").Result()
	if err != nil {
		t.Fatalf("expected exact key catalog::product:id::987654321 in Redis: %v", err)
	}
	if strings.Contains(raw, `"price":"`) {
		t.Fatalf("price must serialize as JSON number, got: %s", raw)
	}
	if !strings.Contains(raw, `"lengthCm":null`) {
		t.Fatalf("nullable field must serialize explicitly as null, got: %s", raw)
	}

	// Hit on both ID and key.
	got, ok := c.GetProductByID(ctx, testID)
	if !ok || got.ProductKey != testKey || !got.Price.Equal(price) {
		t.Fatalf("unexpected cached product: ok=%v got=%+v", ok, got)
	}
	if _, ok := c.GetProductByKey(ctx, testKey); !ok {
		t.Fatal("expected hit on product:key")
	}

	// Evict ID & keys.
	c.EvictProductID(ctx, testID)
	c.EvictAllProductKeys(ctx)

	if _, ok := c.GetProductByID(ctx, testID); ok {
		t.Fatal("expected miss after EvictProductID")
	}
	if _, ok := c.GetProductByKey(ctx, testKey); ok {
		t.Fatal("expected miss after EvictAllProductKeys")
	}

	if metrics.counts["product:id:hit"] != 1 || metrics.counts["product:id:miss"] != 2 {
		t.Fatalf("unexpected cache metrics: %+v", metrics.counts)
	}
}

func TestRedisCacheFallsThroughOnDownRedis(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1", // unreachable
		DialTimeout: 100 * time.Millisecond,
		ReadTimeout: 100 * time.Millisecond,
		MaxRetries:  0,
	})
	defer client.Close()

	metrics := &spyMetrics{}
	c := NewRedisCache(client, time.Minute, time.Minute, metrics, slog.Default())
	if _, ok := c.GetProductByID(context.Background(), 1); ok {
		t.Fatal("expected graceful miss when Redis is unreachable")
	}
	if metrics.counts["product:id:miss"] != 1 {
		t.Fatalf("expected miss recorded, got %+v", metrics.counts)
	}
}
