package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/ecommerce/inventory-service/internal/outbox"
	"github.com/ecommerce/inventory-service/internal/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

const (
	DefaultMaxAttempts  = 3
	DefaultInitialDelay = 500 * time.Millisecond
	DefaultMultiplier   = 2.0
	DefaultMaxDelay     = 4 * time.Second
)

// ErrNonRetryable marks poison messages (bad JSON, missing required fields) routed directly to DLT.
type ErrNonRetryable struct {
	Err error
}

func (e ErrNonRetryable) Error() string { return e.Err.Error() }
func (e ErrNonRetryable) Unwrap() error { return e.Err }

type MessageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

type DLTWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type TopicsConfig struct {
	OrderPlaced       string
	InventoryReserved string
	InventoryFailed   string
	PaymentCompleted  string
	OrderCancelled    string
}

type Options struct {
	Brokers      []string
	GroupID      string
	Topics       TopicsConfig
	Service      *service.InventoryService
	OutboxWriter *outbox.OutboxWriter
	Tracer       trace.Tracer
	LagGauge     *prometheus.GaugeVec
	Logger       *slog.Logger
	MaxAttempts  int
	InitialDelay time.Duration
	Multiplier   float64
	MaxDelay     time.Duration
	SleepFn      func(ctx context.Context, d time.Duration) error
	DLTWriter    DLTWriter
}

func DLTTopicName(topic, group string) string {
	return topic + "." + group + ".DLT"
}

// InventorySagaListener consumes OrderPlaced, PaymentCompleted, and OrderCancelled events,
// applies idempotent state changes, writes outbox replies (using a savepoint on OrderPlaced),
// retries transient failures, and routes poison/exhausted records to same-partition DLTs.
type InventorySagaListener struct {
	brokers      []string
	groupID      string
	topics       TopicsConfig
	svc          *service.InventoryService
	outboxWriter *outbox.OutboxWriter
	tracer       trace.Tracer
	lagGauge     *prometheus.GaugeVec
	logger       *slog.Logger
	maxAttempts  int
	initialDelay time.Duration
	multiplier   float64
	maxDelay     time.Duration
	sleepFn      func(ctx context.Context, d time.Duration) error
	dltWriter    DLTWriter
}

func NewListener(opts Options) *InventorySagaListener {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	initialDelay := opts.InitialDelay
	if initialDelay <= 0 {
		initialDelay = DefaultInitialDelay
	}
	mult := opts.Multiplier
	if mult <= 0 {
		mult = DefaultMultiplier
	}
	maxDelay := opts.MaxDelay
	if maxDelay <= 0 {
		maxDelay = DefaultMaxDelay
	}
	sleepFn := opts.SleepFn
	if sleepFn == nil {
		sleepFn = sleepWithContext
	}
	tracer := opts.Tracer
	if tracer == nil {
		tracer = otel.Tracer("inventory-service")
	}
	dltWriter := opts.DLTWriter
	if dltWriter == nil {
		// CRITICAL: Topic MUST remain empty here because kafka.Message.Topic is set per message!
		dltWriter = &kafka.Writer{
			Addr:                   kafka.TCP(opts.Brokers...),
			Balancer:               &fixedPartitionBalancer{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: false,
		}
	}
	return &InventorySagaListener{
		brokers:      opts.Brokers,
		groupID:      opts.GroupID,
		topics:       opts.Topics,
		svc:          opts.Service,
		outboxWriter: opts.OutboxWriter,
		tracer:       tracer,
		lagGauge:     opts.LagGauge,
		logger:       logger,
		maxAttempts:  maxAttempts,
		initialDelay: initialDelay,
		multiplier:   mult,
		maxDelay:     maxDelay,
		sleepFn:      sleepFn,
		dltWriter:    dltWriter,
	}
}

// Run starts three topic-specific reader loops until ctx is cancelled.
func (l *InventorySagaListener) Run(ctx context.Context) {
	defer func() {
		if err := l.dltWriter.Close(); err != nil {
			l.logger.Warn("kafka dlt writer close failed", "err", err)
		}
	}()

	consumed := []string{
		l.topics.OrderPlaced,
		l.topics.PaymentCompleted,
		l.topics.OrderCancelled,
	}

	var wg sync.WaitGroup
	for _, topic := range consumed {
		if strings.TrimSpace(topic) == "" {
			continue
		}
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        l.brokers,
			GroupID:        l.groupID,
			Topic:          topic,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0, // manual commit per record
			MinBytes:       1,
			MaxBytes:       10e6,
		})
		wg.Add(1)
		go func(t string, r MessageReader) {
			defer wg.Done()
			l.consumeTopic(ctx, t, r)
		}(topic, reader)
	}
	wg.Wait()
}

func (l *InventorySagaListener) consumeTopic(ctx context.Context, topic string, reader MessageReader) {
	defer func() {
		if err := reader.Close(); err != nil {
			l.logger.Warn("kafka reader close failed", "topic", topic, "err", err)
		}
	}()

	l.logger.Info("inventory saga consumer started",
		"topic", topic,
		"group", l.groupID,
		"dltTopic", DLTTopicName(topic, l.groupID),
	)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			l.logger.Warn("kafka fetch failed; retrying", "topic", topic, "err", err)
			if sErr := l.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return
			}
			continue
		}
		if l.lagGauge != nil {
			l.lagGauge.WithLabelValues("inventory-service", topic, l.groupID).Set(float64(reader.Stats().Lag))
		}
		if err := l.HandleMessage(ctx, reader, msg); err != nil {
			l.logger.Error("failed to handle or dead-letter kafka record; not committing offset",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"err", err,
			)
			if sErr := l.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return
			}
		}
	}
}

// HandleMessage extracts W3C traceparent, dispatches by topic, retries transient errors,
// sends non-retryable or exhausted records to same-partition DLT, and commits offset manually.
func (l *InventorySagaListener) HandleMessage(parentCtx context.Context, reader MessageReader, msg kafka.Message) error {
	ctx := otel.GetTextMapPropagator().Extract(parentCtx, headerMapCarrier(msg.Headers))
	ctx, span := l.tracer.Start(ctx, "consumer process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.Int("messaging.kafka.partition", msg.Partition),
			attribute.Int64("messaging.kafka.offset", msg.Offset),
		),
	)
	defer span.End()

	var lastErr error
	delay := l.initialDelay
	for attempt := 1; attempt <= l.maxAttempts; attempt++ {
		err := l.dispatch(ctx, msg)
		if err == nil {
			if reader != nil {
				return reader.CommitMessages(ctx, msg)
			}
			return nil
		}
		var nonRetry ErrNonRetryable
		if errors.As(err, &nonRetry) {
			span.RecordError(err)
			span.SetStatus(codes.Error, "non-retryable error")
			l.logger.Warn("non-retryable message error; routing directly to DLT",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", err)
			if dltErr := l.sendToDLT(ctx, msg, err); dltErr != nil {
				return dltErr
			}
			if reader != nil {
				return reader.CommitMessages(ctx, msg)
			}
			return nil
		}
		lastErr = err
		l.logger.Warn("saga handler attempt failed",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset,
			"attempt", attempt, "maxAttempts", l.maxAttempts, "err", err)
		if attempt < l.maxAttempts {
			if sErr := l.sleepFn(ctx, delay); sErr != nil {
				return sErr
			}
			next := time.Duration(float64(delay) * l.multiplier)
			if next > l.maxDelay {
				next = l.maxDelay
			}
			delay = next
		}
	}

	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "retries exhausted")
	l.logger.Error("saga handler retries exhausted; routing to DLT",
		"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", lastErr)
	if dltErr := l.sendToDLT(ctx, msg, lastErr); dltErr != nil {
		return dltErr
	}
	if reader != nil {
		return reader.CommitMessages(ctx, msg)
	}
	return nil
}

func (l *InventorySagaListener) dispatch(ctx context.Context, msg kafka.Message) error {
	headerEventID := getHeader(msg.Headers, "event-id")
	switch msg.Topic {
	case l.topics.OrderPlaced:
		var ev dto.OrderPlacedEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			return ErrNonRetryable{Err: fmt.Errorf("invalid OrderPlaced JSON: %w", err)}
		}
		if strings.TrimSpace(ev.OrderKey) == "" || len(ev.Lines) == 0 {
			return ErrNonRetryable{Err: errors.New("OrderPlaced requires non-empty orderKey and lines")}
		}
		for _, line := range ev.Lines {
			if strings.TrimSpace(line.ProductKey) == "" || line.Quantity < 1 {
				return ErrNonRetryable{Err: errors.New("OrderPlaced line requires non-empty productKey and quantity >= 1")}
			}
		}
		eventID := headerEventID
		if eventID == "" {
			eventID = "OrderPlaced:" + ev.OrderKey
		}
		return l.HandleOrderPlaced(ctx, eventID, ev)

	case l.topics.PaymentCompleted:
		var ev dto.PaymentCompletedEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			return ErrNonRetryable{Err: fmt.Errorf("invalid PaymentCompleted JSON: %w", err)}
		}
		if strings.TrimSpace(ev.OrderKey) == "" {
			return ErrNonRetryable{Err: errors.New("PaymentCompleted requires non-empty orderKey")}
		}
		eventID := headerEventID
		if eventID == "" {
			eventID = "PaymentCompleted:" + ev.OrderKey
		}
		return l.HandlePaymentCompleted(ctx, eventID, ev)

	case l.topics.OrderCancelled:
		var ev dto.OrderCancelledEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			return ErrNonRetryable{Err: fmt.Errorf("invalid OrderCancelled JSON: %w", err)}
		}
		if strings.TrimSpace(ev.OrderKey) == "" {
			return ErrNonRetryable{Err: errors.New("OrderCancelled requires non-empty orderKey")}
		}
		eventID := headerEventID
		if eventID == "" {
			eventID = "OrderCancelled:" + ev.OrderKey
		}
		return l.HandleOrderCancelled(ctx, eventID, ev)

	default:
		return ErrNonRetryable{Err: fmt.Errorf("unexpected topic %q", msg.Topic)}
	}
}

// HandleOrderPlaced runs idempotency check, reservation inside SAVEPOINT sp_reserve,
// and outbox reply (InventoryReserved or InventoryFailed) atomically in one DB transaction.
// On optimistic lock conflict, the entire transaction rolls back and retries up to 4 times.
func (l *InventorySagaListener) HandleOrderPlaced(ctx context.Context, eventID string, ev dto.OrderPlacedEvent) error {
	delay := service.ReserveInitialBackoff
	for attempt := 1; attempt <= service.ReserveMaxAttempts; attempt++ {
		err := l.svc.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			first, err := l.svc.FirstTimeSeeing(ctx, tx, eventID, "OrderPlaced")
			if err != nil {
				return err
			}
			if !first {
				l.logger.Info("skipping duplicate OrderPlaced event", "eventId", eventID, "orderKey", ev.OrderKey)
				return nil
			}

			if err := tx.Exec("SAVEPOINT sp_reserve").Error; err != nil {
				return err
			}
			linesReserved, resErr := l.svc.ReserveInTx(ctx, tx, ev.OrderKey, ev.Lines)
			if resErr != nil {
				var insuff *service.InsufficientStockError
				if errors.As(resErr, &insuff) {
					if rbErr := tx.Exec("ROLLBACK TO SAVEPOINT sp_reserve").Error; rbErr != nil {
						return rbErr
					}
					if relErr := tx.Exec("RELEASE SAVEPOINT sp_reserve").Error; relErr != nil {
						return relErr
					}
					failPayload := dto.InventoryFailedEvent{
						OrderKey:   ev.OrderKey,
						ProductKey: insuff.ProductKey,
						Reason:     insuff.Error(),
						OccurredAt: time.Now().UTC().Format(time.RFC3339Nano),
					}
					_, outErr := l.outboxWriter.Append(ctx, tx, "Inventory", ev.OrderKey, "InventoryFailed", l.topics.InventoryFailed, failPayload)
					return outErr
				}
				return resErr
			}

			if relErr := tx.Exec("RELEASE SAVEPOINT sp_reserve").Error; relErr != nil {
				return relErr
			}

			okPayload := dto.InventoryReservedEvent{
				OrderKey:      ev.OrderKey,
				Amount:        ev.TotalAmount,
				LinesReserved: linesReserved,
				OccurredAt:    time.Now().UTC().Format(time.RFC3339Nano),
			}
			_, outErr := l.outboxWriter.Append(ctx, tx, "Inventory", ev.OrderKey, "InventoryReserved", l.topics.InventoryReserved, okPayload)
			return outErr
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, service.ErrOptimisticLockConflict) {
			if attempt < service.ReserveMaxAttempts {
				if sErr := l.sleepFn(ctx, delay); sErr != nil {
					return sErr
				}
				delay = time.Duration(float64(delay) * service.ReserveBackoffMultiple)
				continue
			}
			return service.ErrOptimisticLockExhaust
		}
		return err
	}
	return service.ErrOptimisticLockExhaust
}

func (l *InventorySagaListener) HandlePaymentCompleted(ctx context.Context, eventID string, ev dto.PaymentCompletedEvent) error {
	return l.svc.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		first, err := l.svc.FirstTimeSeeing(ctx, tx, eventID, "PaymentCompleted")
		if err != nil {
			return err
		}
		if !first {
			l.logger.Info("skipping duplicate PaymentCompleted event", "eventId", eventID, "orderKey", ev.OrderKey)
			return nil
		}
		_, err = l.svc.ConfirmInTx(ctx, tx, ev.OrderKey)
		return err
	})
}

func (l *InventorySagaListener) HandleOrderCancelled(ctx context.Context, eventID string, ev dto.OrderCancelledEvent) error {
	return l.svc.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		first, err := l.svc.FirstTimeSeeing(ctx, tx, eventID, "OrderCancelled")
		if err != nil {
			return err
		}
		if !first {
			l.logger.Info("skipping duplicate OrderCancelled event", "eventId", eventID, "orderKey", ev.OrderKey)
			return nil
		}
		_, err = l.svc.ReleaseInTx(ctx, tx, ev.OrderKey)
		return err
	})
}

func (l *InventorySagaListener) sendToDLT(ctx context.Context, msg kafka.Message, cause error) error {
	dltTopic := DLTTopicName(msg.Topic, l.groupID)
	headers := make([]kafka.Header, 0, len(msg.Headers)+3)
	headers = append(headers, msg.Headers...)
	headers = append(headers,
		kafka.Header{Key: "dlt-original-topic", Value: []byte(msg.Topic)},
		kafka.Header{Key: "dlt-exception-message", Value: []byte(cause.Error())},
	)
	dltMsg := kafka.Message{
		Topic:     dltTopic,
		Partition: msg.Partition,
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   headers,
	}
	return l.dltWriter.WriteMessages(ctx, dltMsg)
}

func getHeader(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

type fixedPartitionBalancer struct{}

func (b *fixedPartitionBalancer) Balance(msg kafka.Message, partitions ...int) int {
	for _, p := range partitions {
		if p == msg.Partition {
			return p
		}
	}
	if len(partitions) > 0 {
		return partitions[0]
	}
	return msg.Partition
}

type headerMapCarrier []kafka.Header

func (h headerMapCarrier) Get(key string) string {
	for _, hdr := range h {
		if strings.EqualFold(hdr.Key, key) {
			return string(hdr.Value)
		}
	}
	return ""
}

func (h headerMapCarrier) Set(key, value string) {
	// Read-only carrier for extraction.
}

func (h headerMapCarrier) Keys() []string {
	keys := make([]string, len(h))
	for i, hdr := range h {
		keys[i] = hdr.Key
	}
	return keys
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
