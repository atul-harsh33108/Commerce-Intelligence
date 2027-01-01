package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/redis/go-redis/v9"
)

const (
	// Exact key prefixes required by scripts/cache_benchmark.py (`catalog::*`).
	PrefixProductID  = "catalog::product:id::"
	PrefixProductKey = "catalog::product:key::"
	PrefixCategories = "catalog::catalog:categories::"
	KeyCategoriesAll = "catalog::catalog:categories::all"

	CacheNameProductID  = "product:id"
	CacheNameProductKey = "product:key"
	CacheNameCategories = "catalog:categories"

	scanBatchSize = 200
)

// MetricsRecorder receives hit/miss counts for Prometheus cache_gets_total.
type MetricsRecorder interface {
	RecordCacheGet(cacheName, result string)
}

// ProductCache defines cache-aside operations and the exact eviction matrix.
type ProductCache interface {
	GetProductByID(ctx context.Context, id int64) (*dto.ProductResponse, bool)
	SetProductByID(ctx context.Context, id int64, p dto.ProductResponse)
	GetProductByKey(ctx context.Context, productKey string) (*dto.ProductResponse, bool)
	SetProductByKey(ctx context.Context, productKey string, p dto.ProductResponse)
	GetCategories(ctx context.Context) ([]string, bool)
	SetCategories(ctx context.Context, cats []string)
	EvictProductID(ctx context.Context, id int64)
	EvictAllProductKeys(ctx context.Context)
	EvictCategories(ctx context.Context)
	Ping(ctx context.Context) error
}

// RedisCache implements ProductCache using go-redis/v9 with non-blocking SCAN evictions.
type RedisCache struct {
	client        *redis.Client
	productTTL    time.Duration
	categoriesTTL time.Duration
	metrics       MetricsRecorder
	logger        *slog.Logger
}

func NewRedisCache(client *redis.Client, productTTL, categoriesTTL time.Duration, metrics MetricsRecorder, logger *slog.Logger) *RedisCache {
	if productTTL <= 0 {
		productTTL = 10 * time.Minute
	}
	if categoriesTTL <= 0 {
		categoriesTTL = 1 * time.Hour
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &RedisCache{
		client:        client,
		productTTL:    productTTL,
		categoriesTTL: categoriesTTL,
		metrics:       metrics,
		logger:        logger,
	}
}

func ProductIDKey(id int64) string {
	return fmt.Sprintf("%s%d", PrefixProductID, id)
}

func ProductKeyCacheKey(productKey string) string {
	return PrefixProductKey + productKey
}

func (c *RedisCache) Ping(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("redis client not configured")
	}
	return c.client.Ping(ctx).Err()
}

func (c *RedisCache) record(cacheName, result string) {
	if c != nil && c.metrics != nil {
		c.metrics.RecordCacheGet(cacheName, result)
	}
}

func (c *RedisCache) GetProductByID(ctx context.Context, id int64) (*dto.ProductResponse, bool) {
	return c.getProduct(ctx, CacheNameProductID, ProductIDKey(id))
}

func (c *RedisCache) SetProductByID(ctx context.Context, id int64, p dto.ProductResponse) {
	c.setJSON(ctx, ProductIDKey(id), p, c.productTTL)
}

func (c *RedisCache) GetProductByKey(ctx context.Context, productKey string) (*dto.ProductResponse, bool) {
	return c.getProduct(ctx, CacheNameProductKey, ProductKeyCacheKey(productKey))
}

func (c *RedisCache) SetProductByKey(ctx context.Context, productKey string, p dto.ProductResponse) {
	c.setJSON(ctx, ProductKeyCacheKey(productKey), p, c.productTTL)
}

func (c *RedisCache) getProduct(ctx context.Context, cacheName, key string) (*dto.ProductResponse, bool) {
	if c == nil || c.client == nil {
		c.record(cacheName, "miss")
		return nil, false
	}
	val, err := c.client.Get(ctx, key).Result()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			c.logger.Warn("redis GET failed; falling through to DB", "key", key, "err", err)
		}
		c.record(cacheName, "miss")
		return nil, false
	}
	var out dto.ProductResponse
	if err := json.Unmarshal([]byte(val), &out); err != nil {
		c.logger.Warn("redis cached product unmarshal failed; falling through to DB", "key", key, "err", err)
		c.record(cacheName, "miss")
		return nil, false
	}
	c.record(cacheName, "hit")
	return &out, true
}

func (c *RedisCache) GetCategories(ctx context.Context) ([]string, bool) {
	if c == nil || c.client == nil {
		c.record(CacheNameCategories, "miss")
		return nil, false
	}
	val, err := c.client.Get(ctx, KeyCategoriesAll).Result()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			c.logger.Warn("redis GET failed; falling through to DB", "key", KeyCategoriesAll, "err", err)
		}
		c.record(CacheNameCategories, "miss")
		return nil, false
	}
	var out []string
	if err := json.Unmarshal([]byte(val), &out); err != nil {
		c.logger.Warn("redis cached categories unmarshal failed; falling through to DB", "key", KeyCategoriesAll, "err", err)
		c.record(CacheNameCategories, "miss")
		return nil, false
	}
	if out == nil {
		out = []string{}
	}
	c.record(CacheNameCategories, "hit")
	return out, true
}

func (c *RedisCache) SetCategories(ctx context.Context, cats []string) {
	if cats == nil {
		cats = []string{}
	}
	c.setJSON(ctx, KeyCategoriesAll, cats, c.categoriesTTL)
}

func (c *RedisCache) setJSON(ctx context.Context, key string, val any, ttl time.Duration) {
	if c == nil || c.client == nil {
		return
	}
	data, err := json.Marshal(val)
	if err != nil {
		c.logger.Warn("redis marshal failed", "key", key, "err", err)
		return
	}
	if err := c.client.Set(ctx, key, data, ttl).Err(); err != nil {
		c.logger.Warn("redis SET failed", "key", key, "err", err)
	}
}

func (c *RedisCache) EvictProductID(ctx context.Context, id int64) {
	if c == nil || c.client == nil {
		return
	}
	key := ProductIDKey(id)
	if err := c.client.Del(ctx, key).Err(); err != nil {
		c.logger.Warn("redis DEL failed", "key", key, "err", err)
	}
}

func (c *RedisCache) EvictAllProductKeys(ctx context.Context) {
	c.scanAndDelete(ctx, PrefixProductKey+"*")
}

func (c *RedisCache) EvictCategories(ctx context.Context) {
	c.scanAndDelete(ctx, PrefixCategories+"*")
}

func (c *RedisCache) scanAndDelete(ctx context.Context, pattern string) {
	if c == nil || c.client == nil {
		return
	}
	var cursor uint64
	for {
		keys, nextCursor, err := c.client.Scan(ctx, cursor, pattern, scanBatchSize).Result()
		if err != nil {
			c.logger.Warn("redis SCAN failed", "pattern", pattern, "err", err)
			return
		}
		if len(keys) > 0 {
			if err := c.client.Del(ctx, keys...).Err(); err != nil {
				c.logger.Warn("redis DEL batch failed", "pattern", pattern, "count", len(keys), "err", err)
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			return
		}
	}
}
