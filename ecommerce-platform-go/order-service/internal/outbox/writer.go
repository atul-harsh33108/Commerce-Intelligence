package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

// ErrNoActiveTransaction is returned when OutboxWriter.Append is called outside a DB transaction,
// mirroring Spring's Propagation.MANDATORY invariant.
var ErrNoActiveTransaction = errors.New("outbox append requires an active database transaction")

// OutboxWriter writes outbox_events rows inside the caller's database transaction.
type OutboxWriter struct {
	logger *slog.Logger
}

func NewOutboxWriter(logger *slog.Logger) *OutboxWriter {
	if logger == nil {
		logger = slog.Default()
	}
	return &OutboxWriter{logger: logger}
}

// Append marshals payload to JSON inside the transaction, captures the active W3C traceparent,
// and inserts a new row into outbox_events using tx. Fails if tx is not an active transaction.
func (w *OutboxWriter) Append(ctx context.Context, tx *gorm.DB, aggregateType, aggregateID, eventType, topic string, payload any) (uuid.UUID, error) {
	if tx == nil || tx.Statement == nil || tx.Statement.ConnPool == nil {
		return uuid.Nil, ErrNoActiveTransaction
	}
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return uuid.Nil, ErrNoActiveTransaction
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return uuid.Nil, fmt.Errorf("event %s for %s is not serialisable: %w", eventType, aggregateID, err)
	}

	eventID := uuid.New()
	tp := CurrentTraceparent(ctx)

	res := tx.WithContext(ctx).Exec(`
		INSERT INTO outbox_events
			(event_id, aggregate_type, aggregate_id, event_type, topic, payload, created_at, attempts, traceparent)
		VALUES
			($1, $2, $3, $4, $5, $6::jsonb, $7, 0, $8)
	`, eventID, aggregateType, aggregateID, eventType, topic, string(raw), time.Now().UTC(), tp)
	if res.Error != nil {
		return uuid.Nil, fmt.Errorf("insert outbox event %s: %w", eventID, res.Error)
	}

	w.logger.Debug("outbox <- event",
		"eventType", eventType,
		"aggregateId", aggregateID,
		"eventId", eventID.String(),
		"topic", topic,
	)
	return eventID, nil
}

// CurrentTraceparent formats the active OTel span context as a W3C traceparent string,
// or returns nil if ctx has no valid span.
func CurrentTraceparent(ctx context.Context) *string {
	if ctx == nil {
		return nil
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return nil
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	s := fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags)
	return &s
}
