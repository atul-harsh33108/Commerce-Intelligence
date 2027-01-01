package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/ecommerce/order-service/internal/app"
	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/dto"
	"github.com/ecommerce/order-service/internal/migrate"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/security"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/ecommerce/order-service/internal/telemetry"
	"github.com/ecommerce/order-service/migrations"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/shopspring/decimal"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const testJWTSecret = "test-only-signing-key-not-used-anywhere-else-0123456789" // 55 bytes -> HS384

type fakeCatalog struct {
	items map[string]client.ProductSnapshot
}

func (f fakeCatalog) PriceLookup(_ context.Context, _ []string) (map[string]client.ProductSnapshot, error) {
	return f.items, nil
}

type fakeInventory struct {
	released []string
	confirm  []string
}

func (f *fakeInventory) Reserve(_ context.Context, _ string, _ []client.ReserveLine) (int, error) {
	return 1, nil
}
func (f *fakeInventory) Release(_ context.Context, orderKey string) int {
	f.released = append(f.released, orderKey)
	return 1
}
func (f *fakeInventory) Confirm(_ context.Context, orderKey string) int {
	f.confirm = append(f.confirm, orderKey)
	return 1
}

func signToken(t *testing.T, sub, role string, uid int64) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  sub,
		"iss":  "ecommerce",
		"role": role,
		"uid":  uid,
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	s, err := tok.SignedString([]byte(testJWTSecret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func openOrderDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("ORDER_TEST_DSN")
	if dsn == "" {
		dsn = "postgresql://orderdb:orderdb@localhost:5436/orderdb?sslmode=disable&connect_timeout=3"
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		t.Fatalf("connect order-db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql.DB: %v", err)
	}
	if err := migrate.Run(context.Background(), sqlDB, migrations.Files, nil); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestOrderAPI_FlatFreightDecimalsOwnershipAndZipkinSpan(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openOrderDB(t)

	price := decimal.RequireFromString("59.90")
	cat := fakeCatalog{
		items: map[string]client.ProductSnapshot{
			"sku-1": {ProductKey: "sku-1", Name: "Widget", Price: &price, Active: true},
		},
	}
	inv := &fakeInventory{}
	writer := outbox.NewOutboxWriter(nil)
	orderSvc := service.NewOrderService(db, cat, inv, writer, service.TopicsConfig{
		OrderPlaced:    "ecommerce.order.placed",
		OrderConfirmed: "ecommerce.order.confirmed",
		OrderCancelled: "ecommerce.order.cancelled",
	}, nil)

	verifier, err := security.NewJWTVerifier(testJWTSecret, "ecommerce")
	if err != nil {
		t.Fatalf("verifier: %v", err)
	}

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())

	cfg := config.DefaultConfig()
	cfg.JWT.Secret = testJWTSecret
	cfgMgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatalf("cfgMgr: %v", err)
	}

	router := app.NewRouter(app.RouterDeps{
		DB:         db,
		CfgMgr:     cfgMgr,
		OrderSvc:   orderSvc,
		VerifierFn: func() *security.JWTVerifier { return verifier },
		Metrics:    telemetry.NewMetrics(),
		Tracer:     tp.Tracer("order-service"),
	})

	aliceTok := signToken(t, "alice-test", "USER", 801001)
	bobTok := signToken(t, "bob-test", "USER", 801002)
	adminTok := signToken(t, "admin-test", "ADMIN", 801099)

	// 1. POST /api/orders -> 201, numeric decimals, flat 15.00 freight, Location header, exact span name.
	body := []byte(`{"lines":[{"productKey":"sku-1","quantity":2}]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+aliceTok)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("POST /api/orders expected 201, got %d: %s", w.Code, w.Body.String())
	}

	var rawMap map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &rawMap); err != nil {
		t.Fatalf("decode raw response: %v", err)
	}
	// Verify numeric JSON decimal (float64 in map[string]any, NOT string).
	totalNum, ok := rawMap["totalAmount"].(float64)
	if !ok {
		t.Fatalf("expected totalAmount to be JSON number, got %T (%v)", rawMap["totalAmount"], rawMap["totalAmount"])
	}
	// 2 * 59.90 + 15.00 = 134.80
	if totalNum != 134.8 {
		t.Fatalf("expected totalAmount 134.8, got %v", totalNum)
	}
	// Verify explicit null field (failureReason present and null).
	if _, exists := rawMap["failureReason"]; !exists || rawMap["failureReason"] != nil {
		t.Fatalf("expected explicit failureReason: null, got %#v", rawMap["failureReason"])
	}

	var created dto.OrderResponse
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode OrderResponse: %v", err)
	}
	t.Cleanup(func() {
		db.Exec(`DELETE FROM outbox_events WHERE aggregate_id = $1`, created.OrderKey)
		db.Exec(`DELETE FROM orders WHERE order_key = $1`, created.OrderKey)
	})

	if loc := w.Header().Get("Location"); loc != "/api/orders/key/"+created.OrderKey {
		t.Fatalf("unexpected Location header: %q", loc)
	}
	if created.Status != "PENDING" {
		t.Fatalf("expected status PENDING, got %q", created.Status)
	}
	if len(created.Items) != 1 || created.Items[0].FreightAmount.StringFixed(2) != "15.00" {
		t.Fatalf("unexpected items: %+v", created.Items)
	}

	// Verify exact OTel span name "http post /api/orders" + attribute "order.key".
	spans := recorder.Ended()
	var foundSpan bool
	for _, sp := range spans {
		if sp.Name() == "http post /api/orders" {
			foundSpan = true
			var hasOrderKey bool
			for _, attr := range sp.Attributes() {
				if string(attr.Key) == "order.key" && attr.Value.AsString() == created.OrderKey {
					hasOrderKey = true
				}
			}
			if !hasOrderKey {
				t.Fatalf("span %q missing order.key=%s attribute: %v", sp.Name(), created.OrderKey, sp.Attributes())
			}
		}
	}
	if !foundSpan {
		t.Fatalf("expected exact span name 'http post /api/orders', got spans: %v", spans)
	}

	// 2. Ownership check: Bob gets 403 "This order belongs to someone else."
	reqBob := httptest.NewRequest(http.MethodGet, "/api/orders/key/"+created.OrderKey, nil)
	reqBob.Header.Set("Authorization", "Bearer "+bobTok)
	wBob := httptest.NewRecorder()
	router.ServeHTTP(wBob, reqBob)
	if wBob.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for Bob, got %d: %s", wBob.Code, wBob.Body.String())
	}
	var errEnv dto.ErrorResponse
	_ = json.Unmarshal(wBob.Body.Bytes(), &errEnv)
	if errEnv.Message != "This order belongs to someone else." {
		t.Fatalf("unexpected 403 message: %q", errEnv.Message)
	}

	// 3. GET /api/orders/me -> PageResponse with "items": []
	reqMe := httptest.NewRequest(http.MethodGet, "/api/orders/me?page=0&size=10", nil)
	reqMe.Header.Set("Authorization", "Bearer "+aliceTok)
	wMe := httptest.NewRecorder()
	router.ServeHTTP(wMe, reqMe)
	if wMe.Code != http.StatusOK {
		t.Fatalf("GET /api/orders/me expected 200, got %d: %s", wMe.Code, wMe.Body.String())
	}
	var page dto.PageResponse[dto.OrderResponse]
	if err := json.Unmarshal(wMe.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode PageResponse: %v", err)
	}
	if len(page.Content) < 1 || len(page.Content[0].Items) != 0 {
		t.Fatalf("expected >=1 order with empty items slice, got %+v", page.Content)
	}

	// 4. POST /api/orders/key/:key/confirm (USER -> 403, ADMIN -> 200 CONFIRMED)
	reqConfUser := httptest.NewRequest(http.MethodPost, "/api/orders/key/"+created.OrderKey+"/confirm", nil)
	reqConfUser.Header.Set("Authorization", "Bearer "+aliceTok)
	wConfUser := httptest.NewRecorder()
	router.ServeHTTP(wConfUser, reqConfUser)
	if wConfUser.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin confirm, got %d", wConfUser.Code)
	}

	reqConfAdmin := httptest.NewRequest(http.MethodPost, "/api/orders/key/"+created.OrderKey+"/confirm", nil)
	reqConfAdmin.Header.Set("Authorization", "Bearer "+adminTok)
	wConfAdmin := httptest.NewRecorder()
	router.ServeHTTP(wConfAdmin, reqConfAdmin)
	if wConfAdmin.Code != http.StatusOK {
		t.Fatalf("expected 200 for admin confirm, got %d: %s", wConfAdmin.Code, wConfAdmin.Body.String())
	}

	// 5. Cancel CONFIRMED order -> 403
	reqCancel := httptest.NewRequest(http.MethodPost, "/api/orders/key/"+created.OrderKey+"/cancel", nil)
	reqCancel.Header.Set("Authorization", "Bearer "+aliceTok)
	wCancel := httptest.NewRecorder()
	router.ServeHTTP(wCancel, reqCancel)
	if wCancel.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cancelling CONFIRMED order, got %d: %s", wCancel.Code, wCancel.Body.String())
	}
}
