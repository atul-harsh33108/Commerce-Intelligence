package outbox

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

// MessageProducer sends a single Kafka message synchronously.
type MessageProducer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// NewKafkaWriter constructs a durable, key-partitioned kafka.Writer matching platform contract:
// acks=all, sync write timeout 10s, retries=3, no auto-topic-creation.
// CRITICAL kafka-go rule: Topic is intentionally left EMPTY because callers set kafka.Message.Topic.
func NewKafkaWriter(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		MaxAttempts:            3,
		WriteTimeout:           10 * time.Second,
		BatchSize:              1,
		Async:                  false,
		AllowAutoTopicCreation: false,
	}
}

type claimedRow struct {
	EventID       uuid.UUID
	AggregateType string
	AggregateID   string
	EventType     string
	Topic         string
	Payload       string
	Attempts      int
	Traceparent   *string
}

// OutboxPublisher claims unpublished rows with FOR UPDATE SKIP LOCKED, publishes raw JSON
// bytes to Kafka under the original W3C trace, and marks them published.
type OutboxPublisher struct {
	db        *gorm.DB
	producer  MessageProducer
	tracer    trace.Tracer
	batchSize int
	logger    *slog.Logger

	published atomic.Int64
	failures  atomic.Int64
}

func NewOutboxPublisher(db *gorm.DB, producer MessageProducer, tracer trace.Tracer, batchSize int, logger *slog.Logger) *OutboxPublisher {
	if batchSize <= 0 {
		batchSize = 100
	}
	if tracer == nil {
		tracer = otel.Tracer("order-service")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &OutboxPublisher{
		db:        db,
		producer:  producer,
		tracer:    tracer,
		batchSize: batchSize,
		logger:    logger,
	}
}

// PublishBatch claims up to batchSize unpublished rows and sends them in created_at order.
// On the first send error, it increments attempts, stores last_error (truncated to 500 chars),
// and breaks out of the loop to preserve per-key ordering.
func (p *OutboxPublisher) PublishBatch(ctx context.Context) (int, error) {
	if p.db == nil || p.producer == nil {
		return 0, nil
	}

	sent := 0
	err := p.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		rows, err := tx.Raw(`
			SELECT event_id, aggregate_type, aggregate_id, event_type, topic, payload::text, attempts, traceparent
			FROM outbox_events
			WHERE published_at IS NULL
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		`, p.batchSize).Rows()
		if err != nil {
			return fmt.Errorf("claim unpublished outbox rows: %w", err)
		}

		// Read all rows and close cursor before executing UPDATEs on the same pgx transaction connection.
		var batch []claimedRow
		for rows.Next() {
			var r claimedRow
			if err := rows.Scan(
				&r.EventID,
				&r.AggregateType,
				&r.AggregateID,
				&r.EventType,
				&r.Topic,
				&r.Payload,
				&r.Attempts,
				&r.Traceparent,
			); err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan outbox row: %w", err)
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterate outbox rows: %w", err)
		}
		_ = rows.Close()

		if len(batch) == 0 {
			return nil
		}

		for _, ev := range batch {
			if err := p.sendUnderOriginalTrace(ctx, ev); err != nil {
				msg := truncate(fmt.Sprintf("%T: %s", err, err.Error()), 500)
				_ = tx.Exec(
					`UPDATE outbox_events SET attempts = attempts + 1, last_error = $2 WHERE event_id = $1`,
					ev.EventID, msg,
				)
				p.failures.Add(1)
				p.logger.Warn("outbox event publish failed",
					"eventId", ev.EventID.String(),
					"eventType", ev.EventType,
					"attempts", ev.Attempts+1,
					"err", msg,
				)
				// Break to preserve per-key ordering and avoid flooding a down broker.
				break
			}

			if updErr := tx.Exec(
				`UPDATE outbox_events SET published_at = now(), last_error = NULL WHERE event_id = $1`,
				ev.EventID,
			).Error; updErr != nil {
				return fmt.Errorf("mark outbox event %s published: %w", ev.EventID, updErr)
			}
			sent++
			p.published.Add(1)
		}
		return nil
	})
	if err != nil {
		return sent, err
	}
	if sent > 0 {
		p.logger.Debug("outbox published events", "count", sent)
	}
	return sent, nil
}

func (p *OutboxPublisher) sendUnderOriginalTrace(ctx context.Context, ev claimedRow) error {
	headers := []kafka.Header{
		{Key: "event-id", Value: []byte(ev.EventID.String())},
		{Key: "event-type", Value: []byte(ev.EventType)},
	}

	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var span trace.Span
	if parentSC, ok := ParseTraceparent(ev.Traceparent); ok {
		parentCtx := trace.ContextWithRemoteSpanContext(sendCtx, parentSC)
		sendCtx, span = p.tracer.Start(parentCtx, "outbox publish",
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				attribute.String("outbox.event_type", ev.EventType),
				attribute.String("outbox.topic", ev.Topic),
				attribute.String("messaging.destination.name", ev.Topic),
			),
		)
		defer span.End()

		// Inject a single W3C traceparent header derived from the active span.
		if tp := CurrentTraceparent(sendCtx); tp != nil {
			headers = append(headers, kafka.Header{Key: "traceparent", Value: []byte(*tp)})
		}
	}

	// Value is RAW JSON bytes from JSONB column — never double-JSON-encode!
	msg := kafka.Message{
		Topic:   ev.Topic,
		Key:     []byte(ev.AggregateID),
		Value:   []byte(ev.Payload),
		Headers: headers,
	}
	return p.producer.WriteMessages(sendCtx, msg)
}

func (p *OutboxPublisher) PublishedCount() int64 { return p.published.Load() }
func (p *OutboxPublisher) FailureCount() int64   { return p.failures.Load() }

// ParseTraceparent parses a 4-part W3C traceparent (`00-<32hex>-<16hex>-<2hex>`).
func ParseTraceparent(tp *string) (trace.SpanContext, bool) {
	if tp == nil || strings.TrimSpace(*tp) == "" {
		return trace.SpanContext{}, false
	}
	parts := strings.Split(strings.TrimSpace(*tp), "-")
	if len(parts) != 4 || len(parts[0]) != 2 || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return trace.SpanContext{}, false
	}
	traceID, err := trace.TraceIDFromHex(parts[1])
	if err != nil {
		return trace.SpanContext{}, false
	}
	spanID, err := trace.SpanIDFromHex(parts[2])
	if err != nil {
		return trace.SpanContext{}, false
	}
	flagBytes, err := hex.DecodeString(parts[3])
	if err != nil || len(flagBytes) != 1 {
		return trace.SpanContext{}, false
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.TraceFlags(flagBytes[0]),
		Remote:     true,
	})
	if !sc.IsValid() {
		return trace.SpanContext{}, false
	}
	return sc, true
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
