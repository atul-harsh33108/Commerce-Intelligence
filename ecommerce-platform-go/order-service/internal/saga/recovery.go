package saga

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/ecommerce/order-service/internal/model"
	"gorm.io/gorm"
)

// OrderRecoveryJob periodically cancels orders stuck in PENDING or AWAITING_PAYMENT
// past the saga timeout, passing needsRelease = (status == AWAITING_PAYMENT).
type OrderRecoveryJob struct {
	db        *gorm.DB
	saga      *OrderSaga
	timeout   time.Duration
	interval  time.Duration
	enabledFn func() bool
	logger    *slog.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewOrderRecoveryJob(
	db *gorm.DB,
	saga *OrderSaga,
	timeout time.Duration,
	interval time.Duration,
	enabledFn func() bool,
	logger *slog.Logger,
) *OrderRecoveryJob {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if enabledFn == nil {
		enabledFn = func() bool { return true }
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &OrderRecoveryJob{
		db:        db,
		saga:      saga,
		timeout:   timeout,
		interval:  interval,
		enabledFn: enabledFn,
		logger:    logger,
	}
}

func (j *OrderRecoveryJob) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	j.cancel = cancel
	j.wg.Add(1)
	go j.loop(ctx)
}

func (j *OrderRecoveryJob) Stop() {
	if j.cancel != nil {
		j.cancel()
	}
	j.wg.Wait()
}

func (j *OrderRecoveryJob) loop(ctx context.Context) {
	defer j.wg.Done()
	t := time.NewTicker(j.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !j.enabledFn() {
				continue
			}
			if _, err := j.RecoverOnce(ctx); err != nil {
				j.logger.Error("saga recovery sweep failed", "err", err)
			}
		}
	}
}

type stuckOrder struct {
	OrderKey string
	Status   model.OrderStatus
}

// RecoverOnce scans for in-flight orders older than timeout and cancels each in its own tx.
func (j *OrderRecoveryJob) RecoverOnce(ctx context.Context) (int, error) {
	cutoff := time.Now().UTC().Add(-j.timeout)
	var stuck []stuckOrder
	err := j.db.WithContext(ctx).Raw(`
		SELECT order_key, status
		FROM orders
		WHERE status IN ('PENDING', 'AWAITING_PAYMENT')
		  AND created_at < $1
		ORDER BY created_at ASC
	`, cutoff).Scan(&stuck).Error
	if err != nil {
		return 0, err
	}

	recovered := 0
	for _, o := range stuck {
		needsRelease := o.Status == model.StatusAwaitingPayment
		reason := "Saga timed out waiting in state " + string(o.Status)
		if err := j.saga.Cancel(ctx, o.OrderKey, reason, needsRelease); err != nil {
			j.logger.Error("failed to recover stuck order",
				"orderKey", o.OrderKey,
				"status", o.Status,
				"err", err,
			)
			continue
		}
		j.logger.Warn("recovered stuck order",
			"orderKey", o.OrderKey,
			"previousStatus", o.Status,
			"needsRelease", needsRelease,
		)
		recovered++
	}
	return recovered, nil
}
