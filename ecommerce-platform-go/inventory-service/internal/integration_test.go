package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/ecommerce/inventory-service/internal/handler"
	"github.com/ecommerce/inventory-service/internal/migrate"
	"github.com/ecommerce/inventory-service/internal/outbox"
	"github.com/ecommerce/inventory-service/internal/repo"
	"github.com/ecommerce/inventory-service/internal/saga"
	"github.com/ecommerce/inventory-service/internal/security"
	"github.com/ecommerce/inventory-service/internal/service"
	"github.com/ecommerce/inventory-service/internal/telemetry"
	"github.com/ecommerce/inventory-service/migrations"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const (
	testDBDSN     = "postgresql://inventorydb:inventorydb@localhost:5435/inventorydb?sslmode=disable&connect_timeout=3"
	testKafkaAddr = "localhost:9092"
	testSecret    = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	testIssuer    = "ecommerce"
)

func setupLiveDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(postgres.Open(testDBDSN), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		t.Fatalf("connect inventory-db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql.DB: %v", err)
	}
	sqlDB.SetMaxOpenConns(16)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := migrate.Run(ctx, sqlDB, migrations.Files, nil); err != nil {
		t.Fatalf("migrate inventory-db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func makeUserJWT(t *testing.T, role string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "it-user",
		"iss":  testIssuer,
		"role": role,
		"uid":  int64(1),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	s, err := tok.SignedString([]byte(testSecret))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return s
}

func seedStock(t *testing.T, db *gorm.DB, productKey string, onHand int) {
	t.Helper()
	if err := db.Exec(
		`INSERT INTO stock_items (product_key, quantity_on_hand, quantity_reserved, version) VALUES ($1, $2, 0, 0)`,
		productKey, onHand,
	).Error; err != nil {
		t.Fatalf("seed stock %s: %v", productKey, err)
	}
	t.Cleanup(func() {
		db.Exec(`DELETE FROM stock_items WHERE product_key = $1`, productKey)
	})
}

func cleanupOrder(t *testing.T, db *gorm.DB, orderKey string, eventIDs ...string) {
	t.Cleanup(func() {
		db.Exec(`DELETE FROM reservations WHERE order_key = $1`, orderKey)
		db.Exec(`DELETE FROM outbox_events WHERE aggregate_id = $1`, orderKey)
		for _, id := range eventIDs {
			db.Exec(`DELETE FROM processed_events WHERE event_id = $1`, id)
		}
	})
}

func TestLiveHTTPEndpointsAnd409StringFieldErrors(t *testing.T) {
	db := setupLiveDB(t)
	suffix := uuid.NewString()[:8]
	skuA := "it-sku-a-" + suffix
	skuB := "it-sku-b-" + suffix
	orderKey := "it-ord-" + suffix
	seedStock(t, db, skuA, 5)
	seedStock(t, db, skuB, 10)
	cleanupOrder(t, db, orderKey)

	r := repo.NewInventoryRepo(db)
	svc := service.NewInventoryService(r, nil)
	h := handler.NewInventoryHandler(svc, nil)
	v, _ := security.NewJWTVerifier(testSecret, testIssuer)
	router := handler.NewRouter(handler.RouterOptions{
		InventoryHandler: h,
		VerifierFn:       func() *security.JWTVerifier { return v },
	})
	userTok := makeUserJWT(t, "USER")

	// GET single 200
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/inventory/"+skuA, nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET single expected 200, got %d: %s", w.Code, w.Body.String())
	}

	// GET single 404
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/inventory/nonexistent-"+suffix, nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("GET missing expected 404, got %d", w.Code)
	}

	// GET batch comma-separated
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/inventory?productKeys="+skuA+","+skuB, nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET batch comma-sep expected 200, got %d", w.Code)
	}
	var batch []dto.StockResponse
	if err := json.Unmarshal(w.Body.Bytes(), &batch); err != nil || len(batch) != 2 {
		t.Fatalf("GET batch comma-sep expected 2 items, got %v (err=%v)", batch, err)
	}

	// GET batch repeated params
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/inventory?productKeys="+skuA+"&productKeys="+skuB, nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET batch repeated expected 200, got %d", w.Code)
	}
	batch = nil
	if err := json.Unmarshal(w.Body.Bytes(), &batch); err != nil || len(batch) != 2 {
		t.Fatalf("GET batch repeated expected 2 items, got %v (err=%v)", batch, err)
	}

	// POST reserve unauthorized -> 401
	body, _ := json.Marshal(dto.ReserveRequest{OrderKey: orderKey, Lines: []dto.ReserveLine{{ProductKey: skuA, Quantity: 2}}})
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/inventory/reserve", bytes.NewReader(body)))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("reserve without token expected 401, got %d", w.Code)
	}

	// POST reserve 200
	w = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/inventory/reserve", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("reserve expected 200, got %d: %s", w.Code, w.Body.String())
	}

	// POST reserve idempotent replay -> 200, still 1 line reserved and stock unchanged
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/reserve", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("reserve replay expected 200, got %d: %s", w.Code, w.Body.String())
	}
	st, err := svc.GetStock(context.Background(), skuA)
	if err != nil || st.Reserved != 2 || st.Available != 3 {
		t.Fatalf("after replay expected reserved=2 available=3, got %+v (err=%v)", st, err)
	}

	// POST reserve insufficient stock -> 409 with string fieldErrors
	overOrder := "it-over-" + suffix
	cleanupOrder(t, db, overOrder)
	overBody, _ := json.Marshal(dto.ReserveRequest{OrderKey: overOrder, Lines: []dto.ReserveLine{{ProductKey: skuA, Quantity: 4}}})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/reserve", bytes.NewReader(overBody))
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	if w.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", w.Code, w.Body.String())
	}
	var errResp dto.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal 409: %v", err)
	}
	if errResp.FieldErrors["productKey"] != skuA || errResp.FieldErrors["requested"] != "4" || errResp.FieldErrors["available"] != "3" {
		t.Fatalf("unexpected 409 fieldErrors: %+v", errResp.FieldErrors)
	}

	// POST confirm -> onHand 3, reserved 0
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/confirm/"+orderKey, nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("confirm expected 200, got %d", w.Code)
	}
	st, _ = svc.GetStock(context.Background(), skuA)
	if st.OnHand != 3 || st.Reserved != 0 || st.Available != 3 {
		t.Fatalf("after confirm expected 3/0/3, got %+v", st)
	}

	// POST confirm idempotent replay -> linesReserved 0
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/confirm/"+orderKey, nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	var confResp dto.ReservationResponse
	_ = json.Unmarshal(w.Body.Bytes(), &confResp)
	if confResp.LinesReserved != 0 {
		t.Fatalf("confirm replay expected 0, got %+v", confResp)
	}

	// Release flow on skuB
	relOrder := "it-rel-" + suffix
	cleanupOrder(t, db, relOrder)
	relBody, _ := json.Marshal(dto.ReserveRequest{OrderKey: relOrder, Lines: []dto.ReserveLine{{ProductKey: skuB, Quantity: 3}}})
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/reserve", bytes.NewReader(relBody))
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(httptest.NewRecorder(), req)

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/inventory/release/"+relOrder, nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("release expected 200, got %d", w.Code)
	}
	st, _ = svc.GetStock(context.Background(), skuB)
	if st.OnHand != 10 || st.Reserved != 0 || st.Available != 10 {
		t.Fatalf("after release expected 10/0/10, got %+v", st)
	}
}

func TestLiveConcurrentReserveZeroOversell(t *testing.T) {
	db := setupLiveDB(t)
	suffix := uuid.NewString()[:8]
	sku := "it-race-" + suffix
	seedStock(t, db, sku, 3)

	r := repo.NewInventoryRepo(db)
	svc := service.NewInventoryService(r, nil)

	const racers = 10
	var successes atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < racers; i++ {
		ord := fmt.Sprintf("it-race-ord-%s-%d", suffix, i)
		cleanupOrder(t, db, ord)
		wg.Add(1)
		go func(orderKey string) {
			defer wg.Done()
			<-start
			_, err := svc.Reserve(context.Background(), orderKey, []dto.ReserveLine{{ProductKey: sku, Quantity: 1}})
			if err == nil {
				successes.Add(1)
			}
		}(ord)
	}
	close(start)
	wg.Wait()

	st, err := svc.GetStock(context.Background(), sku)
	if err != nil {
		t.Fatalf("get stock after race: %v", err)
	}
	if st.Reserved > st.OnHand {
		t.Fatalf("OVERSELL DETECTED: %+v", st)
	}
	if int(successes.Load()) != st.Reserved {
		t.Fatalf("success count %d != reserved %d", successes.Load(), st.Reserved)
	}
	if successes.Load() == 0 {
		t.Fatalf("expected at least 1 concurrent reservation to succeed")
	}
}

func TestLiveSavepointRollbackAndIdempotency(t *testing.T) {
	db := setupLiveDB(t)
	suffix := uuid.NewString()[:8]
	skuInStock := "it-sp-ok-" + suffix
	skuOutOfStock := "it-sp-oos-" + suffix
	seedStock(t, db, skuInStock, 5)
	seedStock(t, db, skuOutOfStock, 0)

	orderFail := "it-sp-fail-" + suffix
	eventFail := "ev-fail-" + suffix
	orderOK := "it-sp-ok-" + suffix
	eventOK := "ev-ok-" + suffix
	cleanupOrder(t, db, orderFail, eventFail)
	cleanupOrder(t, db, orderOK, eventOK)

	r := repo.NewInventoryRepo(db)
	svc := service.NewInventoryService(r, nil)
	ow := outbox.NewOutboxWriter(nil)
	listener := saga.NewListener(saga.Options{
		Brokers: []string{testKafkaAddr},
		GroupID: "inventory-service",
		Topics: saga.TopicsConfig{
			OrderPlaced:       "ecommerce.order.placed",
			InventoryReserved: "ecommerce.inventory.reserved",
			InventoryFailed:   "ecommerce.inventory.failed",
			PaymentCompleted:  "ecommerce.payment.completed",
			OrderCancelled:    "ecommerce.order.cancelled",
		},
		Service:      svc,
		OutboxWriter: ow,
	})

	// 1. Multi-line OrderPlaced where 1st line succeeds and 2nd line fails -> savepoint rollback!
	failEv := dto.OrderPlacedEvent{
		OrderKey:    orderFail,
		TotalAmount: decimal.RequireFromString("99.50"),
		Lines: []dto.ReserveLine{
			{ProductKey: skuInStock, Quantity: 2},
			{ProductKey: skuOutOfStock, Quantity: 1},
		},
		OccurredAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := listener.HandleOrderPlaced(context.Background(), eventFail, failEv); err != nil {
		t.Fatalf("HandleOrderPlaced fail case returned error: %v", err)
	}

	// Partial reservation on skuInStock MUST be rolled back.
	st, _ := svc.GetStock(context.Background(), skuInStock)
	if st.Reserved != 0 {
		t.Fatalf("expected savepoint rollback of partial reservation, got reserved=%d", st.Reserved)
	}

	// processed_events MUST be committed.
	var procCount int64
	db.Raw(`SELECT COUNT(*) FROM processed_events WHERE event_id = $1`, eventFail).Scan(&procCount)
	if procCount != 1 {
		t.Fatalf("expected processed_events=1, got %d", procCount)
	}

	// Outbox MUST contain InventoryFailed.
	var failOutbox []string
	db.Raw(`SELECT event_type FROM outbox_events WHERE aggregate_id = $1`, orderFail).Scan(&failOutbox)
	if len(failOutbox) != 1 || failOutbox[0] != "InventoryFailed" {
		t.Fatalf("expected 1 InventoryFailed outbox row, got %v", failOutbox)
	}

	// 2. Valid OrderPlaced + duplicate replay -> only 1 InventoryReserved outbox row.
	okEv := dto.OrderPlacedEvent{
		OrderKey:    orderOK,
		TotalAmount: decimal.RequireFromString("45.00"),
		Lines:       []dto.ReserveLine{{ProductKey: skuInStock, Quantity: 2}},
		OccurredAt:  time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := listener.HandleOrderPlaced(context.Background(), eventOK, okEv); err != nil {
		t.Fatalf("HandleOrderPlaced ok case: %v", err)
	}
	if err := listener.HandleOrderPlaced(context.Background(), eventOK, okEv); err != nil {
		t.Fatalf("HandleOrderPlaced duplicate replay: %v", err)
	}
	var okOutbox []string
	db.Raw(`SELECT event_type FROM outbox_events WHERE aggregate_id = $1`, orderOK).Scan(&okOutbox)
	if len(okOutbox) != 1 || okOutbox[0] != "InventoryReserved" {
		t.Fatalf("expected 1 InventoryReserved outbox row after duplicate, got %v", okOutbox)
	}
}

func TestLiveKafkaDLTAndOutboxPublish(t *testing.T) {
	decimal.MarshalJSONWithoutQuotes = true
	db := setupLiveDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	suffix := uuid.NewString()[:8]
	srcTopic := "it.inventory.order.placed." + suffix
	outTopic := "it.inventory.reserved." + suffix
	groupID := "it-inv-group-" + suffix
	dltTopic := saga.DLTTopicName(srcTopic, groupID)

	if err := outbox.EnsureTopics(ctx, []string{testKafkaAddr}, []string{srcTopic, outTopic, dltTopic}, 3, 1, nil); err != nil {
		t.Fatalf("EnsureTopics: %v", err)
	}

	tel := telemetry.New("inventory-service-test", "", nil)
	r := repo.NewInventoryRepo(db)
	svc := service.NewInventoryService(r, nil)
	ow := outbox.NewOutboxWriter(nil)

	listener := saga.NewListener(saga.Options{
		Brokers: []string{testKafkaAddr},
		GroupID: groupID,
		Topics: saga.TopicsConfig{
			OrderPlaced:       srcTopic,
			InventoryReserved: outTopic,
			InventoryFailed:   outTopic,
			PaymentCompleted:  "it.unused.pay." + suffix,
			OrderCancelled:    "it.unused.cancel." + suffix,
		},
		Service:      svc,
		OutboxWriter: ow,
		Tracer:       tel.Tracer,
	})

	// 1. Poison JSON message -> directly routed to same-partition DLT.
	poisonMsg := kafka.Message{
		Topic:     srcTopic,
		Partition: 1,
		Key:       []byte("poison-key"),
		Value:     []byte("{not-json"),
	}
	if err := listener.HandleMessage(ctx, nil, poisonMsg); err != nil {
		t.Fatalf("HandleMessage poison failed: %v", err)
	}

	dltReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{testKafkaAddr},
		Topic:       dltTopic,
		Partition:   1,
		StartOffset: kafka.FirstOffset,
		MaxWait:     2 * time.Second,
	})
	defer dltReader.Close()
	dltMsg, err := dltReader.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("expected poison message on DLT partition 1: %v", err)
	}
	if string(dltMsg.Value) != "{not-json" {
		t.Fatalf("unexpected DLT value: %q", string(dltMsg.Value))
	}

	// 2. OutboxPublisher publishes raw JSON to outTopic (kafka.Writer.Topic stays empty).
	orderKey := "it-kafka-ord-" + suffix
	cleanupOrder(t, db, orderKey)
	err = db.Transaction(func(tx *gorm.DB) error {
		_, err := ow.Append(ctx, tx, "Inventory", orderKey, "InventoryReserved", outTopic, dto.InventoryReservedEvent{
			OrderKey:      orderKey,
			Amount:        decimal.RequireFromString("59.90"),
			LinesReserved: 1,
			OccurredAt:    time.Now().UTC().Format(time.RFC3339Nano),
		})
		return err
	})
	if err != nil {
		t.Fatalf("append outbox: %v", err)
	}

	kw := outbox.NewKafkaWriter([]string{testKafkaAddr})
	defer kw.Close()
	pub := outbox.NewOutboxPublisher(db, kw, tel.Tracer, 100, nil)
	if _, err := pub.PublishBatch(ctx); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}

	// Verify event published on outTopic with raw JSON (numeric amount, not quoted string).
	outReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{testKafkaAddr},
		GroupID:     "it-verify-" + suffix,
		Topic:       outTopic,
		StartOffset: kafka.FirstOffset,
		MaxWait:     2 * time.Second,
	})
	defer outReader.Close()
	got, err := outReader.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("read published outbox message: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(got.Value, &rawMap); err != nil {
		t.Fatalf("expected raw JSON (not double-encoded), got %q: %v", string(got.Value), err)
	}
	if _, isNum := rawMap["amount"].(float64); !isNum {
		t.Fatalf("expected numeric amount in JSON, got %T (%v)", rawMap["amount"], rawMap["amount"])
	}
}
