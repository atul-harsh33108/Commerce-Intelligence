package saga_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/order-service/internal/migrate"
	"github.com/ecommerce/order-service/internal/model"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/saga"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/ecommerce/order-service/migrations"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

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

func insertOrder(t *testing.T, db *gorm.DB, status model.OrderStatus, createdAt time.Time) string {
	t.Helper()
	key := "saga-test-" + uuid.NewString()
	cust := "saga-cust"
	uid := int64(777)
	o := model.Order{
		OrderKey:    key,
		CustomerKey: &cust,
		UserID:      &uid,
		Status:      status,
		TotalAmount: decimal.RequireFromString("45.00"),
		CreatedAt:   createdAt,
		UpdatedAt:   createdAt,
	}
	if err := db.Create(&o).Error; err != nil {
		t.Fatalf("insert order: %v", err)
	}
	t.Cleanup(func() {
		db.Exec(`DELETE FROM outbox_events WHERE aggregate_id = $1`, key)
		db.Exec(`DELETE FROM orders WHERE order_key = $1`, key)
	})
	return key
}

func newTestSaga(db *gorm.DB) *saga.OrderSaga {
	return saga.NewOrderSaga(db, outbox.NewOutboxWriter(nil), service.TopicsConfig{
		OrderPlaced:    "ecommerce.order.placed",
		OrderConfirmed: "ecommerce.order.confirmed",
		OrderCancelled: "ecommerce.order.cancelled",
	}, nil)
}

func TestOrderSaga_HappyPathAndIdempotency(t *testing.T) {
	db := openOrderDB(t)
	s := newTestSaga(db)
	ctx := context.Background()

	key := insertOrder(t, db, model.StatusPending, time.Now().UTC())

	// Unknown orderKey must not error.
	if err := s.OnInventoryReserved(ctx, saga.InventoryReservedEvent{OrderKey: "does-not-exist"}); err != nil {
		t.Fatalf("unknown orderKey should be ignored: %v", err)
	}

	// PENDING -> AWAITING_PAYMENT
	if err := s.OnInventoryReserved(ctx, saga.InventoryReservedEvent{OrderKey: key}); err != nil {
		t.Fatalf("OnInventoryReserved: %v", err)
	}
	var o model.Order
	db.Where("order_key = ?", key).First(&o)
	if o.Status != model.StatusAwaitingPayment || o.ReservedAt == nil {
		t.Fatalf("expected AWAITING_PAYMENT with reserved_at set, got status=%s reserved_at=%v", o.Status, o.ReservedAt)
	}

	// AWAITING_PAYMENT -> CONFIRMED + OrderConfirmed outbox event
	if err := s.OnPaymentCompleted(ctx, saga.PaymentCompletedEvent{OrderKey: key, PaymentID: 42}); err != nil {
		t.Fatalf("OnPaymentCompleted: %v", err)
	}
	db.Where("order_key = ?", key).First(&o)
	if o.Status != model.StatusConfirmed || o.PaidAt == nil || o.ApprovedAt == nil {
		t.Fatalf("expected CONFIRMED with paid_at/approved_at set, got %+v", o)
	}

	// Duplicate PaymentCompleted is ignored.
	if err := s.OnPaymentCompleted(ctx, saga.PaymentCompletedEvent{OrderKey: key, PaymentID: 42}); err != nil {
		t.Fatalf("duplicate OnPaymentCompleted: %v", err)
	}
	var cnt int64
	db.Raw(`SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1 AND event_type = 'OrderConfirmed'`, key).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("expected exactly 1 OrderConfirmed event, got %d", cnt)
	}
}

func TestOrderSaga_LongReasonTruncatedInDBFullInEvent(t *testing.T) {
	db := openOrderDB(t)
	s := newTestSaga(db)
	ctx := context.Background()

	key := insertOrder(t, db, model.StatusAwaitingPayment, time.Now().UTC())
	longReason := strings.Repeat("X", 300)

	if err := s.OnPaymentFailed(ctx, saga.PaymentFailedEvent{OrderKey: key, Reason: longReason}); err != nil {
		t.Fatalf("OnPaymentFailed: %v", err)
	}

	var o model.Order
	db.Where("order_key = ?", key).First(&o)
	if o.Status != model.StatusCanceled {
		t.Fatalf("expected CANCELED, got %s", o.Status)
	}
	if o.FailureReason == nil || len(*o.FailureReason) != 255 {
		t.Fatalf("expected DB failure_reason truncated to 255 chars, got len=%d", len(*o.FailureReason))
	}

	var rawPayload string
	db.Raw(`SELECT payload::text FROM outbox_events WHERE aggregate_id = $1 AND event_type = 'OrderCancelled'`, key).Scan(&rawPayload)
	var ev service.OrderCancelledEvent
	if err := json.Unmarshal([]byte(rawPayload), &ev); err != nil {
		t.Fatalf("decode OrderCancelled: %v", err)
	}
	if !ev.NeedsRelease {
		t.Fatalf("expected NeedsRelease=true on PaymentFailed")
	}
	expectedFull := "Payment failed: " + longReason
	if ev.Reason != expectedFull {
		t.Fatalf("expected full reason length %d in outbox event, got %d", len(expectedFull), len(ev.Reason))
	}
}

func TestOrderRecoveryJob_CancelsStuckOrdersWithCorrectNeedsRelease(t *testing.T) {
	db := openOrderDB(t)
	s := newTestSaga(db)
	ctx := context.Background()

	old := time.Now().UTC().Add(-5 * time.Minute)
	pendingKey := insertOrder(t, db, model.StatusPending, old)
	awaitingKey := insertOrder(t, db, model.StatusAwaitingPayment, old)

	job := saga.NewOrderRecoveryJob(db, s, 2*time.Minute, 30*time.Second, nil, nil)
	recovered, err := job.RecoverOnce(ctx)
	if err != nil {
		t.Fatalf("RecoverOnce: %v", err)
	}
	if recovered < 2 {
		t.Fatalf("expected >=2 recovered orders, got %d", recovered)
	}

	var rawPending, rawAwaiting string
	db.Raw(`SELECT payload::text FROM outbox_events WHERE aggregate_id = $1 AND event_type = 'OrderCancelled'`, pendingKey).Scan(&rawPending)
	db.Raw(`SELECT payload::text FROM outbox_events WHERE aggregate_id = $1 AND event_type = 'OrderCancelled'`, awaitingKey).Scan(&rawAwaiting)

	var evPending, evAwaiting service.OrderCancelledEvent
	_ = json.Unmarshal([]byte(rawPending), &evPending)
	_ = json.Unmarshal([]byte(rawAwaiting), &evAwaiting)

	if evPending.NeedsRelease {
		t.Fatalf("expected needsRelease=false for PENDING timeout")
	}
	if !evAwaiting.NeedsRelease {
		t.Fatalf("expected needsRelease=true for AWAITING_PAYMENT timeout")
	}
}
