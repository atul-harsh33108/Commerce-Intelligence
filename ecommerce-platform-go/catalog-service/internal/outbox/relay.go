package outbox

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

const (
	StuckCheckInterval = 60 * time.Second
	StuckThreshold     = 5 * time.Minute
)

// OutboxRelay periodically drives OutboxPublisher.PublishBatch and logs ERROR alerts
// for events stuck unpublished for longer than 5 minutes.
type OutboxRelay struct {
	db           *gorm.DB
	publisher    *OutboxPublisher
	pollInterval time.Duration
	enabledFn    func() bool
	logger       *slog.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewOutboxRelay(db *gorm.DB, publisher *OutboxPublisher, pollInterval time.Duration, enabledFn func() bool, logger *slog.Logger) *OutboxRelay {
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	if enabledFn == nil {
		enabledFn = func() bool { return true }
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &OutboxRelay{
		db:           db,
		publisher:    publisher,
		pollInterval: pollInterval,
		enabledFn:    enabledFn,
		logger:       logger,
	}
}

func (r *OutboxRelay) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	r.cancel = cancel

	r.wg.Add(2)
	go r.pollLoop(ctx)
	go r.stuckMonitorLoop(ctx)
}

func (r *OutboxRelay) Stop() {
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
}

func (r *OutboxRelay) pollLoop(ctx context.Context) {
	defer r.wg.Done()
	t := time.NewTicker(r.pollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !r.enabledFn() {
				continue
			}
			if _, err := r.publisher.PublishBatch(ctx); err != nil {
				r.logger.Error("outbox relay pass failed", "err", err)
			}
		}
	}
}

func (r *OutboxRelay) stuckMonitorLoop(ctx context.Context) {
	defer r.wg.Done()
	// Initial delay of 60s, then every 60s (matches Java @Scheduled(fixedDelay=60000, initialDelay=60000)).
	t := time.NewTicker(StuckCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !r.enabledFn() {
				continue
			}
			r.CheckStuckEvents(ctx)
		}
	}
}

type staleSummary struct {
	EventID   uuid.UUID
	EventType string
	Attempts  int
	LastError *string
}

func (r *OutboxRelay) CheckStuckEvents(ctx context.Context) {
	if r.db == nil {
		return
	}
	cutoff := time.Now().UTC().Add(-StuckThreshold)
	var rows []staleSummary
	err := r.db.WithContext(ctx).Raw(`
		SELECT event_id, event_type, attempts, last_error
		FROM outbox_events
		WHERE published_at IS NULL AND created_at < $1
		ORDER BY created_at ASC
	`, cutoff).Scan(&rows).Error
	if err != nil {
		r.logger.Warn("failed to check stuck outbox events", "err", err)
		return
	}
	if len(rows) > 0 {
		oldest := rows[0]
		lastErr := ""
		if oldest.LastError != nil {
			lastErr = *oldest.LastError
		}
		r.logger.Error("outbox events have been unpublished for over 5 minutes",
			"count", len(rows),
			"oldestEventId", oldest.EventID.String(),
			"oldestEventType", oldest.EventType,
			"attempts", oldest.Attempts,
			"lastError", lastErr,
		)
	}
}

// PendingCount queries SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL
// for the Prometheus outbox_pending gauge.
func PendingCount(ctx context.Context, db *gorm.DB) (int64, error) {
	if db == nil {
		return 0, nil
	}
	var count int64
	err := db.WithContext(ctx).Raw(`SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&count).Error
	return count, err
}
