package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/catalog-service/internal/cache"
	"github.com/ecommerce/catalog-service/internal/config"
	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/handler"
	"github.com/ecommerce/catalog-service/internal/migrate"
	"github.com/ecommerce/catalog-service/internal/model"
	"github.com/ecommerce/catalog-service/internal/outbox"
	"github.com/ecommerce/catalog-service/internal/repository"
	"github.com/ecommerce/catalog-service/internal/security"
	"github.com/ecommerce/catalog-service/internal/service"
	"github.com/ecommerce/catalog-service/internal/telemetry"
	"github.com/ecommerce/catalog-service/migrations"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const testJWTSecret = "test-only-signing-key-not-used-anywhere-else-0123456789" // 55 bytes -> HS384

func mintToken(t *testing.T, username, role string) string {
	t.Helper()
	now := time.Now()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  username,
		"iss":  "ecommerce",
		"role": role,
		"uid":  1,
		"iat":  now.Unix(),
		"exp":  now.Add(10 * time.Minute).Unix(),
	})
	s, err := tok.SignedString([]byte(testJWTSecret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

type testEnv struct {
	db      *gorm.DB
	redis   *redis.Client
	tel     *telemetry.Telemetry
	router  http.Handler
	repo    *repository.ProductRepository
	cache   *cache.RedisCache
	writer  *outbox.OutboxWriter
	topic   string
	brokers []string
}

func setupEnv(t *testing.T) *testEnv {
	t.Helper()
	dbURL := os.Getenv("TEST_DB_URL")
	if dbURL == "" {
		dbURL = "postgres://catalogdb:catalogdb@localhost:5434/catalogdb?sslmode=disable&connect_timeout=2"
	}
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	kafkaRaw := os.Getenv("TEST_KAFKA_BROKERS")
	if kafkaRaw == "" {
		kafkaRaw = "localhost:9092"
	}
	brokers := strings.Split(kafkaRaw, ",")

	db, err := gorm.Open(postgres.Open(dbURL), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		t.Skipf("catalog-db not reachable (%s): %v", dbURL, err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db.DB(): %v", err)
	}
	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(pingCtx); err != nil {
		t.Skipf("catalog-db ping failed (%s): %v", dbURL, err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := migrate.Run(context.Background(), sqlDB, migrations.Files, logger); err != nil {
		t.Fatalf("migrate.Run: %v", err)
	}

	rc := redis.NewClient(&redis.Options{
		Addr:        redisAddr,
		DialTimeout: 1 * time.Second,
		ReadTimeout: 1 * time.Second,
	})
	if err := rc.Ping(context.Background()).Err(); err != nil {
		t.Logf("warning: redis not reachable at %s, cache tests will fall through: %v", redisAddr, err)
	}
	t.Cleanup(func() { _ = rc.Close() })

	tel := telemetry.New("catalog-service", "", logger)
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	cfg := config.DefaultConfig()
	cfg.JWT.Secret = testJWTSecret
	cfgMgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	verifier, err := security.NewJWTVerifier(testJWTSecret, "ecommerce")
	if err != nil {
		t.Fatalf("verifier: %v", err)
	}

	productCache := cache.NewRedisCache(rc, 10*time.Minute, time.Hour, tel, logger)
	repo := repository.NewProductRepository(db)
	writer := outbox.NewOutboxWriter(logger)
	topic := "ecommerce.product.updated"
	svc := service.NewProductService(repo, productCache, writer, func() string { return topic }, logger)

	router := handler.NewRouter(handler.RouterOptions{
		ProductHandler:  handler.NewProductHandler(svc, logger),
		ActuatorHandler: handler.NewActuatorHandler(cfgMgr, sqlDB.PingContext, productCache.Ping, tel.Registry, nil),
		VerifierFn:      func() *security.JWTVerifier { return verifier },
		Telemetry:       tel,
		Logger:          logger,
	})

	return &testEnv{
		db:      db,
		redis:   rc,
		tel:     tel,
		router:  router,
		repo:    repo,
		cache:   productCache,
		writer:  writer,
		topic:   topic,
		brokers: brokers,
	}
}

func (e *testEnv) seedThree(t *testing.T) (idAAA, idBBB, idCCC int64) {
	t.Helper()
	ctx := context.Background()

	// Remember pre-existing product count to avoid destroying Olist data if populated.
	var existing int64
	_ = e.db.Model(&model.Product{}).Count(&existing).Error
	if existing > 0 {
		t.Skipf("catalogdb already populated with %d rows; skipping destructive seed tests", existing)
	}

	flush := func() {
		_ = e.db.Exec("DELETE FROM outbox_events WHERE aggregate_id IN ('aaa111','bbb222','ccc333','zzz999')").Error
		_ = e.db.Exec("DELETE FROM products WHERE product_key IN ('aaa111','bbb222','ccc333','zzz999')").Error
		e.cache.EvictAllProductKeys(ctx)
		e.cache.EvictCategories(ctx)
	}
	flush()
	t.Cleanup(flush)

	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	decPtr := func(s string) *decimal.Decimal { d := decimal.RequireFromString(s); return &d }

	rows := []model.Product{
		{
			ProductKey: "aaa111", Name: "health_beauty #aaa111",
			CategoryKey: strPtr("beleza_saude"), Category: strPtr("health_beauty"),
			Price: decPtr("59.90"), WeightGrams: intPtr(300), PhotosQty: intPtr(2), Active: true,
		},
		{
			ProductKey: "bbb222", Name: "computers_accessories #bbb222",
			CategoryKey: strPtr("informatica_acessorios"), Category: strPtr("computers_accessories"),
			Price: decPtr("129.00"), WeightGrams: intPtr(800), PhotosQty: intPtr(1), Active: true,
		},
		{
			ProductKey: "ccc333", Name: "health_beauty #ccc333",
			CategoryKey: strPtr("beleza_saude"), Category: strPtr("health_beauty"),
			Price: decPtr("19.90"), WeightGrams: intPtr(100), PhotosQty: intPtr(3), Active: true,
		},
	}
	for i := range rows {
		if err := e.db.Create(&rows[i]).Error; err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
		id := rows[i].ID
		t.Cleanup(func() { e.cache.EvictProductID(ctx, id) })
	}
	return rows[0].ID, rows[1].ID, rows[2].ID
}

func doReq(r http.Handler, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	var rd io.Reader
	if body != "" {
		rd = bytes.NewBufferString(body)
	}
	req := httptest.NewRequest(method, target, rd)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

// Ports all 13 ProductApiIntegrationTest cases from Java verbatim.
func TestProductApiIntegration13Cases(t *testing.T) {
	env := setupEnv(t)
	idAAA, idBBB, _ := env.seedThree(t)

	// 1. GET /api/products/{id} -> 200, numeric price.
	t.Run("01_getByIdReturnsPersistedRow", func(t *testing.T) {
		rec := doReq(env.router, http.MethodGet, fmt.Sprintf("/api/products/%d", idAAA), "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), `"price":"`) {
			t.Fatalf("price must be numeric JSON, got %s", rec.Body.String())
		}
		var resp dto.ProductResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.ProductKey != "aaa111" || *resp.Category != "health_beauty" || !resp.Price.Equal(decimal.RequireFromString("59.90")) {
			t.Fatalf("unexpected response: %+v", resp)
		}
	})

	// 2. GET /api/products/999999 -> 404 standard envelope.
	t.Run("02_missingProductIs404", func(t *testing.T) {
		rec := doReq(env.router, http.MethodGet, "/api/products/999999", "", nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var er dto.ErrorResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &er)
		if er.Status != 404 || er.Error != "Not Found" || er.Path != "/api/products/999999" {
			t.Fatalf("unexpected error envelope: %+v", er)
		}
	})

	// 3. GET /api/products?size=2 -> totalElements=3, totalPages=2, content.len=2.
	t.Run("03_browseUnfiltered", func(t *testing.T) {
		rec := doReq(env.router, http.MethodGet, "/api/products?size=2", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var page dto.PageResponse[dto.ProductResponse]
		_ = json.Unmarshal(rec.Body.Bytes(), &page)
		if page.TotalElements != 3 || page.TotalPages != 2 || len(page.Content) != 2 {
			t.Fatalf("unexpected page: %+v", page)
		}
	})

	// 4. GET /api/products?category=health_beauty&maxPrice=20.00 -> totalElements=1, ccc333.
	t.Run("04_browseFiltered", func(t *testing.T) {
		rec := doReq(env.router, http.MethodGet, "/api/products?category=health_beauty&maxPrice=20.00", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var page dto.PageResponse[dto.ProductResponse]
		_ = json.Unmarshal(rec.Body.Bytes(), &page)
		if page.TotalElements != 1 || page.Content[0].ProductKey != "ccc333" {
			t.Fatalf("unexpected filtered page: %+v", page)
		}
	})

	// 5. GET /api/categories -> ["computers_accessories", "health_beauty"].
	t.Run("05_categories", func(t *testing.T) {
		rec := doReq(env.router, http.MethodGet, "/api/categories", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var cats []string
		_ = json.Unmarshal(rec.Body.Bytes(), &cats)
		if len(cats) != 2 || cats[0] != "computers_accessories" || cats[1] != "health_beauty" {
			t.Fatalf("unexpected categories: %v", cats)
		}
	})

	// 6. POST /api/products/bulk with ["aaa111","nope","bbb222"] -> length 2.
	t.Run("06_bulkLookupOmitsUnknownKeys", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products/bulk", `{"productKeys":["aaa111","nope","bbb222"]}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var items []dto.ProductResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &items)
		if len(items) != 2 {
			t.Fatalf("expected 2 items, got %d", len(items))
		}
	})

	// 7. POST /api/products no token -> 401.
	t.Run("07_writeWithoutTokenIs401", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products", `{"productKey":"zzz999","name":"x","category":"toys","price":1.00}`, nil)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	// 8. POST /api/products USER token -> 403.
	t.Run("08_writeAsUserIs403", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products",
			`{"productKey":"zzz999","name":"x","category":"toys","price":1.00}`,
			map[string]string{"Authorization": "Bearer " + mintToken(t, "shopper", "USER")})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	// 9. POST /api/products forged X-Auth-Role: ADMIN (no token) -> 401.
	t.Run("09_forgedIdentityHeaderIsIgnored", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products",
			`{"productKey":"zzz999","name":"x","category":"toys","price":1.00}`,
			map[string]string{"X-Auth-Role": "ADMIN", "X-Auth-User": "attacker"})
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	adminHdr := map[string]string{"Authorization": "Bearer " + mintToken(t, "admin", "ADMIN")}

	// 10. POST /api/products ADMIN token -> 201 + Location + persisted.
	t.Run("10_adminCanCreate", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products",
			`{"productKey":"zzz999","name":"toys #zzz999","category":"toys","price":9.99}`,
			adminHdr)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Location") == "" {
			t.Fatal("expected Location header")
		}
		if _, err := env.repo.FindByKey(context.Background(), "zzz999"); err != nil {
			t.Fatalf("expected persisted zzz999: %v", err)
		}
	})

	// 11. POST /api/products duplicate productKey -> 409.
	t.Run("11_duplicateKeyIs409", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products",
			`{"productKey":"aaa111","name":"dupe","category":"toys","price":9.99}`,
			adminHdr)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	// 12. POST /api/products invalid body -> 400 with fieldErrors.{productKey,name,price}.
	t.Run("12_validationNamesFields", func(t *testing.T) {
		rec := doReq(env.router, http.MethodPost, "/api/products",
			`{"productKey":"","name":"","category":"toys","price":-1}`,
			adminHdr)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var er dto.ErrorResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &er)
		for _, k := range []string{"productKey", "name", "price"} {
			if er.FieldErrors[k] == "" {
				t.Fatalf("expected fieldErrors.%s, got %+v", k, er.FieldErrors)
			}
		}
	})

	// 13. DELETE /api/products/{id} ADMIN token -> 204, active=false in DB, browse shows totalElements=2 (counting original 3 minus bbb222; zzz999 was created in case 10 so remove zzz999 first).
	t.Run("13_deleteIsSoft", func(t *testing.T) {
		_ = env.db.Exec("DELETE FROM products WHERE product_key = 'zzz999'").Error
		rec := doReq(env.router, http.MethodDelete, fmt.Sprintf("/api/products/%d", idBBB), "", adminHdr)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		p, err := env.repo.FindByID(context.Background(), idBBB)
		if err != nil || p.Active {
			t.Fatalf("expected bbb222 active=false, err=%v p=%+v", err, p)
		}
		browseRec := doReq(env.router, http.MethodGet, "/api/products", "", nil)
		var page dto.PageResponse[dto.ProductResponse]
		_ = json.Unmarshal(browseRec.Body.Bytes(), &page)
		if page.TotalElements != 2 {
			t.Fatalf("expected totalElements=2 after soft delete, got %d", page.TotalElements)
		}
	})
}

func TestCacheEvictionReindexOptimisticLockAndKafkaOutbox(t *testing.T) {
	env := setupEnv(t)
	idAAA, idBBB, _ := env.seedThree(t)
	adminHdr := map[string]string{"Authorization": "Bearer " + mintToken(t, "admin", "ADMIN")}
	ctx := context.Background()

	// Cache population & exact key check.
	rec := doReq(env.router, http.MethodGet, fmt.Sprintf("/api/products/%d", idAAA), "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get aaa111: %d", rec.Code)
	}
	if env.redis.Ping(ctx).Err() == nil {
		if exists, _ := env.redis.Exists(ctx, fmt.Sprintf("catalog::product:id::%d", idAAA)).Result(); exists != 1 {
			t.Fatalf("expected Redis key catalog::product:id::%d to exist", idAAA)
		}
		// Second GET -> cache hit counter visible in Prometheus.
		_ = doReq(env.router, http.MethodGet, fmt.Sprintf("/api/products/%d", idAAA), "", nil)
		promRec := doReq(env.router, http.MethodGet, "/actuator/prometheus", "", nil)
		if !strings.Contains(promRec.Body.String(), `cache_gets_total{application="catalog-service",cache="product:id",result="hit"} 1`) {
			t.Fatalf("expected cache hit metric in /actuator/prometheus:\n%s", promRec.Body.String())
		}

		// PUT evicts product:id and product:key.
		putRec := doReq(env.router, http.MethodPut, fmt.Sprintf("/api/products/%d", idAAA),
			`{"productKey":"aaa111","name":"updated","category":"health_beauty","price":69.90}`, adminHdr)
		if putRec.Code != http.StatusOK {
			t.Fatalf("PUT status=%d body=%s", putRec.Code, putRec.Body.String())
		}
		if exists, _ := env.redis.Exists(ctx, fmt.Sprintf("catalog::product:id::%d", idAAA)).Result(); exists != 0 {
			t.Fatal("expected product:id cache evicted after PUT")
		}
	}

	// Optimistic locking conflict.
	err := env.db.Transaction(func(tx *gorm.DB) error {
		p, err := env.repo.FindByIDTx(ctx, tx, idBBB)
		if err != nil {
			return err
		}
		return env.repo.UpdateOptimisticTx(ctx, tx, p, p.Version+99)
	})
	if err != repository.ErrOptimistic {
		t.Fatalf("expected ErrOptimistic on stale version, got %v", err)
	}

	// Reindex queues outbox rows for all products (including inactive).
	_ = env.db.Exec("UPDATE products SET active = false WHERE id = ?", idBBB).Error
	_ = env.db.Exec("DELETE FROM outbox_events WHERE aggregate_id IN ('aaa111','bbb222','ccc333')").Error
	reRec := doReq(env.router, http.MethodPost, "/api/products/reindex?batchSize=2", "", adminHdr)
	if reRec.Code != http.StatusOK {
		t.Fatalf("reindex status=%d body=%s", reRec.Code, reRec.Body.String())
	}
	var reResp dto.ReindexResponse
	_ = json.Unmarshal(reRec.Body.Bytes(), &reResp)
	if reResp.Queued != 3 {
		t.Fatalf("expected 3 queued outbox events, got %d", reResp.Queued)
	}

	// Outbox PublishBatch against live Kafka (skip cleanly if Kafka not reachable).
	if err := outbox.EnsureTopic(ctx, env.brokers, env.topic, 3, 1, slog.Default()); err != nil {
		t.Skipf("kafka not available at %v: %v", env.brokers, err)
	}
	kw := outbox.NewKafkaWriter(env.brokers)
	defer kw.Close()

	pub := outbox.NewOutboxPublisher(env.db, kw, env.tel.Tracer, 50, slog.Default())
	sent, err := pub.PublishBatch(ctx)
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if sent < 3 {
		t.Fatalf("expected >=3 sent events, got %d", sent)
	}

	// Verify at least one published message on Kafka is raw JSON (not double-encoded string)
	// by probing partitions 0..2 (product keys hash across 3 partitions).
	foundRaw := false
	for part := 0; part < 3 && !foundRaw; part++ {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers:     env.brokers,
			Topic:       env.topic,
			Partition:   part,
			StartOffset: kafka.FirstOffset,
			MinBytes:    1,
			MaxBytes:    10e6,
		})
		rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		msg, rErr := reader.ReadMessage(rCtx)
		cancel()
		_ = reader.Close()
		if rErr != nil {
			continue
		}
		trimmed := bytes.TrimSpace(msg.Value)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			t.Fatalf("expected raw JSON object on Kafka (not double-encoded), got: %s", string(msg.Value))
		}
		var decoded map[string]any
		if err := json.Unmarshal(msg.Value, &decoded); err != nil {
			t.Fatalf("unmarshal kafka payload: %v", err)
		}
		foundRaw = true
	}
	if !foundRaw {
		t.Fatalf("did not read any message from topic %s across partitions 0..2", env.topic)
	}
}
