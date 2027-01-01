package saga

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/ecommerce/order-service/internal/model"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/service"
	"gorm.io/gorm"
)

// OrderSaga drives the order state machine in response to Kafka events and the recovery job.
// Every handler is idempotent by current order status; unknown orderKeys are logged WARN and ignored.
type OrderSaga struct {
	db     *gorm.DB
	outbox *outbox.OutboxWriter
	topics service.TopicsConfig
	logger *slog.Logger
}

func NewOrderSaga(db *gorm.DB, writer *outbox.OutboxWriter, topics service.TopicsConfig, logger *slog.Logger) *OrderSaga {
	if logger == nil {
		logger = slog.Default()
	}
	if writer == nil {
		writer = outbox.NewOutboxWriter(logger)
	}
	return &OrderSaga{
		db:     db,
		outbox: writer,
		topics: topics,
		logger: logger,
	}
}

// OnInventoryReserved transitions PENDING -> AWAITING_PAYMENT and sets reserved_at.
func (s *OrderSaga) OnInventoryReserved(ctx context.Context, ev InventoryReservedEvent) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var order model.Order
		err := tx.Where("order_key = ?", ev.OrderKey).First(&order).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			s.logger.Warn("saga ignoring InventoryReserved for unknown orderKey", "orderKey", ev.OrderKey)
			return nil
		}
		if err != nil {
			return err
		}
		if order.Status != model.StatusPending {
			s.logger.Debug("saga ignoring InventoryReserved in state", "orderKey", ev.OrderKey, "status", order.Status)
			return nil
		}
		now := time.Now().UTC()
		return tx.Model(&model.Order{}).Where("id = ?", order.ID).Updates(map[string]any{
			"status":      model.StatusAwaitingPayment,
			"reserved_at": now,
			"updated_at":  now,
			"version":     gorm.Expr("version + 1"),
		}).Error
	})
}

// OnInventoryFailed cancels the order with needsRelease=false.
func (s *OrderSaga) OnInventoryFailed(ctx context.Context, ev InventoryFailedEvent) error {
	reason := "Out of stock: " + ev.Reason
	return s.Cancel(ctx, ev.OrderKey, reason, false)
}

// OnPaymentCompleted transitions the order to CONFIRMED and emits OrderConfirmed via the outbox.
// If already CONFIRMED, it is ignored; if CANCELED, an ERROR is logged (refund owed).
func (s *OrderSaga) OnPaymentCompleted(ctx context.Context, ev PaymentCompletedEvent) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var order model.Order
		err := tx.Where("order_key = ?", ev.OrderKey).First(&order).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			s.logger.Warn("saga ignoring PaymentCompleted for unknown orderKey", "orderKey", ev.OrderKey)
			return nil
		}
		if err != nil {
			return err
		}
		if order.Status == model.StatusConfirmed {
			s.logger.Debug("saga ignoring duplicate PaymentCompleted for CONFIRMED order", "orderKey", ev.OrderKey)
			return nil
		}
		if order.Status == model.StatusCanceled {
			s.logger.Error("payment completed for already CANCELED order; refund owed",
				"orderKey", ev.OrderKey,
				"paymentId", ev.PaymentID,
				"amount", ev.Amount.String(),
			)
			return nil
		}

		now := time.Now().UTC()
		if err := tx.Model(&model.Order{}).Where("id = ?", order.ID).Updates(map[string]any{
			"status":      model.StatusConfirmed,
			"paid_at":     now,
			"approved_at": now,
			"updated_at":  now,
			"version":     gorm.Expr("version + 1"),
		}).Error; err != nil {
			return err
		}

		outEv := service.OrderConfirmedEvent{
			OrderKey:    order.OrderKey,
			UserID:      order.UserID,
			TotalAmount: order.TotalAmount,
			OccurredAt:  now.Format(time.RFC3339Nano),
		}
		_, err = s.outbox.Append(ctx, tx, service.AggregateTypeOrder, order.OrderKey, "OrderConfirmed", s.topics.OrderConfirmed, outEv)
		return err
	})
}

// OnPaymentFailed cancels the order with needsRelease=true and emits OrderCancelled via the outbox.
func (s *OrderSaga) OnPaymentFailed(ctx context.Context, ev PaymentFailedEvent) error {
	reason := "Payment failed: " + ev.Reason
	return s.Cancel(ctx, ev.OrderKey, reason, true)
}

// Cancel marks the order CANCELED (truncating DB failure_reason to 255 chars) and emits
// OrderCancelled carrying the FULL reason string and needsRelease flag.
func (s *OrderSaga) Cancel(ctx context.Context, orderKey, reason string, needsRelease bool) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var order model.Order
		err := tx.Where("order_key = ?", orderKey).First(&order).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			s.logger.Warn("saga ignoring cancel for unknown orderKey", "orderKey", orderKey)
			return nil
		}
		if err != nil {
			return err
		}
		if order.Status == model.StatusCanceled || order.Status == model.StatusConfirmed {
			s.logger.Debug("saga ignoring cancel for terminal order", "orderKey", orderKey, "status", order.Status)
			return nil
		}

		now := time.Now().UTC()
		dbReason := service.TruncateReason(reason)
		if err := tx.Model(&model.Order{}).Where("id = ?", order.ID).Updates(map[string]any{
			"status":         model.StatusCanceled,
			"failure_reason": dbReason,
			"compensated_at": now,
			"updated_at":     now,
			"version":        gorm.Expr("version + 1"),
		}).Error; err != nil {
			return err
		}

		outEv := service.OrderCancelledEvent{
			OrderKey:     order.OrderKey,
			Reason:       reason, // FULL untruncated string
			NeedsRelease: needsRelease,
			OccurredAt:   now.Format(time.RFC3339Nano),
		}
		_, err = s.outbox.Append(ctx, tx, service.AggregateTypeOrder, order.OrderKey, "OrderCancelled", s.topics.OrderCancelled, outEv)
		return err
	})
}
