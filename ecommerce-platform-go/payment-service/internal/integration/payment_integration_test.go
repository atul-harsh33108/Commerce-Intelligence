package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ecommerce/payment-service/internal/config"
	"github.com/ecommerce/payment-service/internal/dto"
	"github.com/ecommerce/payment-service/internal/handler"
	"github.com/ecommerce/payment-service/internal/migrate"
	"github.com/ecommerce/payment-service/internal/model"
	"github.com/ecommerce/payment-service/internal/outbox"
	"github.com/ecommerce/payment-service/internal/saga"
	"github.com/ecommerce/payment-service/internal/security"
	"github.com/ecommerce/payment-service/internal/service"
	"github.com/ecommerce/payment-service/internal/telemetry"
	"github.com/ecommerce/payment-service/migrations"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const (
	testJWTSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	defaultDBDSN  = "postgresql://paymentdb:paymentdb@localhost:5437/paymentdb?sslmode=disable&connect_timeout=3"
	defaultBroker = "localhost:9092"
)

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DB_DSN")
	if dsn == "" {
		dsn = defaultDBDSN
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		t.Fatalf("connect payment-db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("unwrap sql.DB: %v", err)
	}
	sqlDB.SetMaxOpenConns(16)
	t.Cleanup(func() { _ = sqlDB.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := migrate.Run(ctx, sqlDB, migrations.Files, nil); err != nil {
		t.Fatalf("run migrations: %v", err)
	}
	return db
}

func makeJWT(t *testing.T, role string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "itest-user",
		"iss":  "ecommerce",
		"role": role,
		"uid":  int64(42),
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	s, err := tok.SignedString([]byte(testJWTSecret))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return s
}

func cleanupOrder(t *testing.T, db *gorm.DB, orderKey string) {
	t.Helper()
	t.Cleanup(func() {
		db.Exec(`DELETE FROM outbox_events WHERE aggregate_id = ?`, orderKey)
		db.Exec(`DELETE FROM payments WHERE order_key = ?`, orderKey)
	})
}

func setupRouter(t *testing.T, db *gorm.DB, svc *service.PaymentService) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	cfg := config.DefaultConfig()
	cfg.JWT.Secret = testJWTSecret
	mgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	verifier, err := security.NewJWTVerifier(testJWTSecret, "ecommerce")
	if err != nil {
		t.Fatalf("jwt verifier: %v", err)
	}
	sqlDB, _ := db.DB()
	tel := telemetry.New("payment-service", "", nil)
	return handler.NewRouter(
		handler.NewPaymentHandler(svc),
		handler.NewActuatorHandler(mgr, sqlDB, tel.Registry, nil),
		func() *security.JWTVerifier { return verifier },
		tel,
	)
}

func TestPaymentHTTP_IdempotencyRefundAnd404(t *testing.T) {
	db := openTestDB(t)
	svc := service.NewPaymentService(db, 0.0, 5*time.Millisecond)
	r := setupRouter(t, db, svc)

	orderKey := "it-http-" + uuid.NewString()[:8]
	cleanupOrder(t, db, orderKey)

	userTok := makeJWT(t, "USER")
	adminTok := makeJWT(t, "ADMIN")

	// 1. Unknown order GET -> 404.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/payments/order/"+orderKey, nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown order, got %d (%s)", w.Code, w.Body.String())
	}

	// 2. Pay CAPTURED -> 200 with numeric amount and explicit null failureReason.
	payBody := fmt.Sprintf(`{"orderKey":"%s","sequential":1,"method":"CREDIT_CARD","installments":1,"amount":59.90}`, orderKey)
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments", bytes.NewBufferString(payBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on pay, got %d (%s)", w.Code, w.Body.String())
	}
	rawJSON := w.Body.String()
	if strings.Contains(rawJSON, `"amount":"`) {
		t.Fatalf("amount must be JSON number, got %s", rawJSON)
	}
	if !strings.Contains(rawJSON, `"failureReason":null`) {
		t.Fatalf("failureReason must be explicit null, got %s", rawJSON)
	}
	var first dto.PaymentResponse
	if err := json.Unmarshal(w.Body.Bytes(), &first); err != nil {
		t.Fatalf("decode first payment: %v", err)
	}
	if first.Status != model.StatusCaptured || first.Sequential != 1 {
		t.Fatalf("unexpected first payment: %+v", first)
	}

	// 3. Idempotent replay returns identical ID, DB row count still 1.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments", bytes.NewBufferString(payBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on replay, got %d (%s)", w.Code, w.Body.String())
	}
	var replay dto.PaymentResponse
	_ = json.Unmarshal(w.Body.Bytes(), &replay)
	if replay.ID != first.ID {
		t.Fatalf("expected replay ID %d, got %d", first.ID, replay.ID)
	}
	var count int64
	db.Model(&model.Payment{}).Where("order_key = ?", orderKey).Count(&count)
	if count != 1 {
		t.Fatalf("expected 1 payment row after replay, got %d", count)
	}

	// 4. Refund with USER -> 403.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments/order/"+orderKey+"/refund", nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for USER refund, got %d", w.Code)
	}

	// 5. Refund with ADMIN -> 200, append-only negative sequential row.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments/order/"+orderKey+"/refund?reason=Test+comp", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for ADMIN refund, got %d (%s)", w.Code, w.Body.String())
	}
	var refund dto.PaymentResponse
	_ = json.Unmarshal(w.Body.Bytes(), &refund)
	if refund.Status != model.StatusRefunded || refund.Sequential != -1 || refund.ID == first.ID {
		t.Fatalf("unexpected refund row: %+v", refund)
	}
	if refund.FailureReason == nil || *refund.FailureReason != "Test comp" {
		t.Fatalf("unexpected refund reason: %+v", refund.FailureReason)
	}

	// 6. Idempotent refund replay returns identical refund ID.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments/order/"+orderKey+"/refund?reason=Test+comp", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on refund replay, got %d", w.Code)
	}
	var refundReplay dto.PaymentResponse
	_ = json.Unmarshal(w.Body.Bytes(), &refundReplay)
	if refundReplay.ID != refund.ID {
		t.Fatalf("expected refund replay ID %d, got %d", refund.ID, refundReplay.ID)
	}

	// 7. GET returns both rows ordered by payment_sequential ASC (-1, then 1).
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/payments/order/"+orderKey, nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET order payments, got %d", w.Code)
	}
	var list []dto.PaymentResponse
	_ = json.Unmarshal(w.Body.Bytes(), &list)
	if len(list) != 2 || list[0].Sequential != -1 || list[1].Sequential != 1 {
		t.Fatalf("expected [-1, 1] ordered rows, got %+v", list)
	}

	// 8. Refund unknown order -> 404.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/payments/order/unknown-"+uuid.NewString()[:8]+"/refund", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on refund unknown order, got %d", w.Code)
	}
}

func TestPayment_ConcurrentDuplicateKeyRace(t *testing.T) {
	db := openTestDB(t)
	svc := service.NewPaymentService(db, 0.0, 5*time.Millisecond)

	orderKey := "it-race-" + uuid.NewString()[:8]
	cleanupOrder(t, db, orderKey)

	const workers = 10
	ids := make([]int64, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			p, err := svc.Pay(context.Background(), service.PayInput{
				OrderKey:     orderKey,
				Sequential:   1,
				Method:       model.MethodCreditCard,
				Installments: 1,
				Amount:       decimal.RequireFromString("123.45"),
			})
			ids[idx] = p.ID
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d failed: %v", i, err)
		}
	}
	for i := 1; i < workers; i++ {
		if ids[i] != ids[0] {
			t.Fatalf("expected all workers to receive same payment ID %d, worker %d got %d", ids[0], i, ids[i])
		}
	}
	var count int64
	db.Model(&model.Payment{}).Where("order_key = ?", orderKey).Count(&count)
	if count != 1 {
		t.Fatalf("expected exactly 1 DB row after 10-way race, got %d", count)
	}
}

type noopReader struct {
	committed []kafka.Message
}

func (n *noopReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (n *noopReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	n.committed = append(n.committed, msgs...)
	return nil
}

func (n *noopReader) Stats() kafka.ReaderStats { return kafka.ReaderStats{} }
func (n *noopReader) Close() error             { return nil }

func TestSagaListener_CompletedFailedAndMalformedDLT(t *testing.T) {
	db := openTestDB(t)
	broker := os.Getenv("TEST_KAFKA_BROKER")
	if broker == "" {
		broker = defaultBroker
	}
	brokers := []string{broker}

	groupID := "payment-service"
	invTopic := config.DefaultTopicInventoryReserved
	compTopic := config.DefaultTopicPaymentCompleted
	failTopic := config.DefaultTopicPaymentFailed
	dltTopic := saga.DLTTopicName(invTopic, groupID)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := outbox.EnsureTopics(ctx, brokers, 3, 1, nil, invTopic, compTopic, failTopic, dltTopic); err != nil {
		t.Fatalf("ensure kafka topics: %v", err)
	}

	// Case 1: CAPTURED -> PaymentCompleted outbox row.
	okOrder := "it-saga-ok-" + uuid.NewString()[:8]
	cleanupOrder(t, db, okOrder)

	okReader := &noopReader{}
	okSvc := service.NewPaymentService(db, 0.0, 1*time.Millisecond)
	okListener := saga.NewPaymentSagaListener(saga.Options{
		Brokers:                brokers,
		GroupID:                groupID,
		InventoryReservedTopic: invTopic,
		PaymentCompletedTopic:  compTopic,
		PaymentFailedTopic:     failTopic,
		DB:                     db,
		PaymentService:         okSvc,
		OutboxWriter:           outbox.NewOutboxWriter(nil),
		ReaderBuilder:          func() saga.MessageReader { return okReader },
	})

	okEventBytes, _ := json.Marshal(dto.InventoryReservedEvent{
		OrderKey:      okOrder,
		Amount:        decimal.RequireFromString("45.00"),
		LinesReserved: 2,
		OccurredAt:    time.Now().UTC(),
	})
	if err := okListener.HandleMessage(ctx, kafka.Message{
		Topic:     invTopic,
		Partition: 0,
		Offset:    1,
		Key:       []byte(okOrder),
		Value:     okEventBytes,
	}); err != nil {
		t.Fatalf("handle valid InventoryReserved: %v", err)
	}
	if len(okReader.committed) != 1 {
		t.Fatalf("expected offset committed for valid message")
	}

	var eventType, topic, payload string
	row := db.Raw(`SELECT event_type, topic, payload::text FROM outbox_events WHERE aggregate_id = ?`, okOrder).Row()
	if err := row.Scan(&eventType, &topic, &payload); err != nil {
		t.Fatalf("scan PaymentCompleted outbox row: %v", err)
	}
	if eventType != "PaymentCompleted" || topic != compTopic {
		t.Fatalf("expected PaymentCompleted/%s, got %s/%s", compTopic, eventType, topic)
	}
	if !strings.Contains(payload, okOrder) {
		t.Fatalf("unexpected PaymentCompleted payload: %s", payload)
	}

	// Case 2: failureRate=1.0 -> DECLINED + PaymentFailed outbox row (does NOT return error).
	failOrder := "it-saga-fail-" + uuid.NewString()[:8]
	cleanupOrder(t, db, failOrder)

	failReader := &noopReader{}
	failSvc := service.NewPaymentService(db, 1.0, 1*time.Millisecond)
	failListener := saga.NewPaymentSagaListener(saga.Options{
		Brokers:                brokers,
		GroupID:                groupID,
		InventoryReservedTopic: invTopic,
		PaymentCompletedTopic:  compTopic,
		PaymentFailedTopic:     failTopic,
		DB:                     db,
		PaymentService:         failSvc,
		OutboxWriter:           outbox.NewOutboxWriter(nil),
		ReaderBuilder:          func() saga.MessageReader { return failReader },
	})

	failEventBytes, _ := json.Marshal(dto.InventoryReservedEvent{
		OrderKey:      failOrder,
		Amount:        decimal.RequireFromString("88.50"),
		LinesReserved: 1,
		OccurredAt:    time.Now().UTC(),
	})
	if err := failListener.HandleMessage(ctx, kafka.Message{
		Topic:     invTopic,
		Partition: 0,
		Offset:    2,
		Key:       []byte(failOrder),
		Value:     failEventBytes,
	}); err != nil {
		t.Fatalf("handle DECLINED InventoryReserved should not error: %v", err)
	}
	var failPayment model.Payment
	if err := db.Where("order_key = ?", failOrder).First(&failPayment).Error; err != nil {
		t.Fatalf("load declined payment: %v", err)
	}
	if failPayment.Status != model.StatusDeclined {
		t.Fatalf("expected DECLINED, got %s", failPayment.Status)
	}
	row = db.Raw(`SELECT event_type, topic, payload::text FROM outbox_events WHERE aggregate_id = ?`, failOrder).Row()
	if err := row.Scan(&eventType, &topic, &payload); err != nil {
		t.Fatalf("scan PaymentFailed outbox row: %v", err)
	}
	if eventType != "PaymentFailed" || topic != failTopic {
		t.Fatalf("expected PaymentFailed/%s, got %s/%s", failTopic, eventType, topic)
	}

	// Case 3: Malformed JSON -> routed directly to same-partition DLT on real Kafka broker.
	poisonKey := "it-poison-" + uuid.NewString()[:8]
	targetPartition := 1
	dltReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       dltTopic,
		Partition:   targetPartition,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    1e6,
	})
	defer dltReader.Close()

	if err := okListener.HandleMessage(ctx, kafka.Message{
		Topic:     invTopic,
		Partition: targetPartition,
		Offset:    99,
		Key:       []byte(poisonKey),
		Value:     []byte(`{not-valid-json`),
	}); err != nil {
		t.Fatalf("malformed JSON should route to DLT and commit: %v", err)
	}

	readCtx, readCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readCancel()
	for {
		m, err := dltReader.ReadMessage(readCtx)
		if err != nil {
			t.Fatalf("did not observe poison message %s on DLT %s partition %d: %v", poisonKey, dltTopic, targetPartition, err)
		}
		if string(m.Key) == poisonKey {
			if m.Partition != targetPartition {
				t.Fatalf("expected DLT partition %d, got %d", targetPartition, m.Partition)
			}
			break
		}
	}
}
