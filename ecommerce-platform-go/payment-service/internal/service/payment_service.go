package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/ecommerce/payment-service/internal/model"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
)

const (
	DeclinedGatewayReason = "Declined by the simulated payment gateway"
	DefaultRefundReason   = "Saga compensation"
)

var (
	ErrNoPayments        = errors.New("no payments for order")
	ErrNoCapturedPayment = errors.New("no captured payment to refund for order")
	ErrInvalidArgument   = errors.New("invalid payment request")
)

// PayInput is the validated domain input for charging an order payment.
type PayInput struct {
	OrderKey     string
	Sequential   int
	Method       string
	Installments int
	Amount       decimal.Decimal
}

// ConfigProvider returns the current failure rate and simulated latency dynamically
// (so POST /actuator/refresh can update them without restart).
type ConfigProvider interface {
	FailureRate() float64
	Latency() time.Duration
}

type staticConfigProvider struct {
	failureRate float64
	latency     time.Duration
}

func (s staticConfigProvider) FailureRate() float64   { return s.failureRate }
func (s staticConfigProvider) Latency() time.Duration { return s.latency }

// PaymentService implements idempotent payment capture, lookup, and append-only refunds.
type PaymentService struct {
	db      *gorm.DB
	cfg     ConfigProvider
	randFn  func() float64
	sleepFn func(ctx context.Context, d time.Duration) error
	logger  *slog.Logger
}

type Option func(*PaymentService)

func WithConfigProvider(p ConfigProvider) Option {
	return func(s *PaymentService) {
		if p != nil {
			s.cfg = p
		}
	}
}

func WithRand(fn func() float64) Option {
	return func(s *PaymentService) {
		if fn != nil {
			s.randFn = fn
		}
	}
}

func WithSleep(fn func(ctx context.Context, d time.Duration) error) Option {
	return func(s *PaymentService) {
		if fn != nil {
			s.sleepFn = fn
		}
	}
}

func WithLogger(l *slog.Logger) Option {
	return func(s *PaymentService) {
		if l != nil {
			s.logger = l
		}
	}
}

func NewPaymentService(db *gorm.DB, failureRate float64, latency time.Duration, opts ...Option) *PaymentService {
	s := &PaymentService{
		db:      db,
		cfg:     staticConfigProvider{failureRate: failureRate, latency: latency},
		randFn:  rand.Float64,
		sleepFn: sleepWithContext,
		logger:  slog.Default(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Pay executes an idempotent payment in its own transaction.
func (s *PaymentService) Pay(ctx context.Context, in PayInput) (model.Payment, error) {
	var result model.Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var innerErr error
		result, innerErr = s.PayInTx(ctx, tx, in)
		return innerErr
	})
	return result, err
}

// PayInTx executes an idempotent payment inside the caller's active transaction.
// Uniqueness is on idempotency_key = "<orderKey>:<sequential>", never on order_key alone.
// Uses INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING * + re-SELECT so a
// concurrent duplicate-key race NEVER aborts the caller's transaction.
func (s *PaymentService) PayInTx(ctx context.Context, tx *gorm.DB, in PayInput) (model.Payment, error) {
	if strings.TrimSpace(in.OrderKey) == "" {
		return model.Payment{}, fmt.Errorf("%w: orderKey must not be blank", ErrInvalidArgument)
	}
	if in.Sequential < 1 {
		return model.Payment{}, fmt.Errorf("%w: sequential must be >= 1", ErrInvalidArgument)
	}
	method := strings.ToUpper(strings.TrimSpace(in.Method))
	if !model.ValidMethods[method] {
		return model.Payment{}, fmt.Errorf("%w: unsupported method %q", ErrInvalidArgument, in.Method)
	}
	if in.Installments < 1 {
		return model.Payment{}, fmt.Errorf("%w: installments must be >= 1", ErrInvalidArgument)
	}
	if in.Amount.LessThanOrEqual(decimal.Zero) {
		return model.Payment{}, fmt.Errorf("%w: amount must be > 0", ErrInvalidArgument)
	}

	key := fmt.Sprintf("%s:%d", in.OrderKey, in.Sequential)

	// Step 1: Lookup existing row; if found return immediately (no sleep!).
	existing, found, err := findByIdempotencyKey(ctx, tx, key)
	if err != nil {
		return model.Payment{}, err
	}
	if found {
		return existing, nil
	}

	// Step 2: Simulate gateway latency.
	if lat := s.cfg.Latency(); lat > 0 {
		if err := s.sleepFn(ctx, lat); err != nil {
			return model.Payment{}, err
		}
	}

	// Step 3: Roll failure rate.
	status := model.StatusCaptured
	var failureReason *string
	if fr := s.cfg.FailureRate(); fr > 0 && s.randFn() < fr {
		status = model.StatusDeclined
		r := DeclinedGatewayReason
		failureReason = &r
	}

	// Step 4: Conflict-safe insert inside the caller's transaction.
	row, inserted, err := insertIdempotent(ctx, tx, model.Payment{
		OrderKey:          in.OrderKey,
		PaymentSequential: in.Sequential,
		Method:            method,
		Installments:      in.Installments,
		Amount:            in.Amount,
		Status:            status,
		FailureReason:     failureReason,
		IdempotencyKey:    key,
	})
	if err != nil {
		return model.Payment{}, err
	}
	if inserted {
		s.logger.Info("payment processed",
			"orderKey", row.OrderKey,
			"sequential", row.PaymentSequential,
			"paymentId", row.ID,
			"status", row.Status,
			"amount", row.Amount.String(),
		)
		return row, nil
	}

	// Conflict occurred (concurrent winner committed same idempotency_key): re-SELECT.
	existing, found, err = findByIdempotencyKey(ctx, tx, key)
	if err != nil {
		return model.Payment{}, err
	}
	if !found {
		return model.Payment{}, fmt.Errorf("idempotent payment %s conflicted but could not be reloaded", key)
	}
	return existing, nil
}

// GetByOrderKey returns all payments for orderKey ordered by payment_sequential ASC.
func (s *PaymentService) GetByOrderKey(ctx context.Context, orderKey string) ([]model.Payment, error) {
	var payments []model.Payment
	err := s.db.WithContext(ctx).
		Where("order_key = ?", orderKey).
		Order("payment_sequential ASC").
		Find(&payments).Error
	if err != nil {
		return nil, fmt.Errorf("query payments for order %s: %w", orderKey, err)
	}
	if len(payments) == 0 {
		return nil, fmt.Errorf("%w: No payments for order %s", ErrNoPayments, orderKey)
	}
	return payments, nil
}

// Refund finds the first CAPTURED payment for orderKey (ordered by payment_sequential ASC)
// and appends a NEW REFUNDED row with payment_sequential = -original.sequential and
// idempotency_key = "<orderKey>:-<seq>". Idempotent on that negative-sequential key.
func (s *PaymentService) Refund(ctx context.Context, orderKey, reason string) (model.Payment, error) {
	if strings.TrimSpace(reason) == "" {
		reason = DefaultRefundReason
	}
	var result model.Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var original model.Payment
		err := tx.WithContext(ctx).
			Where("order_key = ? AND status = ?", orderKey, model.StatusCaptured).
			Order("payment_sequential ASC").
			First(&original).Error
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return fmt.Errorf("%w: No captured payment to refund for order %s", ErrNoCapturedPayment, orderKey)
			}
			return fmt.Errorf("find captured payment for order %s: %w", orderKey, err)
		}

		refundSeq := -original.PaymentSequential
		refundKey := fmt.Sprintf("%s:%d", orderKey, refundSeq)

		existing, found, err := findByIdempotencyKey(ctx, tx, refundKey)
		if err != nil {
			return err
		}
		if found {
			result = existing
			return nil
		}

		reasonCopy := truncate(reason, 255)
		row, inserted, err := insertIdempotent(ctx, tx, model.Payment{
			OrderKey:          orderKey,
			PaymentSequential: refundSeq,
			Method:            original.Method,
			Installments:      1,
			Amount:            original.Amount,
			Status:            model.StatusRefunded,
			FailureReason:     &reasonCopy,
			IdempotencyKey:    refundKey,
		})
		if err != nil {
			return err
		}
		if inserted {
			s.logger.Info("payment refunded",
				"orderKey", orderKey,
				"refundId", row.ID,
				"sequential", row.PaymentSequential,
				"amount", row.Amount.String(),
			)
			result = row
			return nil
		}

		existing, found, err = findByIdempotencyKey(ctx, tx, refundKey)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("idempotent refund %s conflicted but could not be reloaded", refundKey)
		}
		result = existing
		return nil
	})
	return result, err
}

func findByIdempotencyKey(ctx context.Context, tx *gorm.DB, key string) (model.Payment, bool, error) {
	var p model.Payment
	err := tx.WithContext(ctx).
		Where("idempotency_key = ?", key).
		First(&p).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return model.Payment{}, false, nil
		}
		return model.Payment{}, false, fmt.Errorf("lookup payment by idempotency_key %s: %w", key, err)
	}
	return p, true, nil
}

func insertIdempotent(ctx context.Context, tx *gorm.DB, p model.Payment) (model.Payment, bool, error) {
	var inserted model.Payment
	res := tx.WithContext(ctx).Raw(`
		INSERT INTO payments
			(order_key, payment_sequential, method, installments, amount, status, failure_reason, idempotency_key, version, created_at, updated_at)
		VALUES
			($1, $2, $3, $4, $5, $6, $7, $8, 0, now(), now())
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, order_key, payment_sequential, method, installments, amount, status, failure_reason, idempotency_key, version, created_at, updated_at
	`, p.OrderKey, p.PaymentSequential, p.Method, p.Installments, p.Amount, p.Status, p.FailureReason, p.IdempotencyKey).Scan(&inserted)
	if res.Error != nil {
		return model.Payment{}, false, fmt.Errorf("insert payment %s: %w", p.IdempotencyKey, res.Error)
	}
	if res.RowsAffected == 0 || inserted.ID == 0 {
		return model.Payment{}, false, nil
	}
	return inserted, true, nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
