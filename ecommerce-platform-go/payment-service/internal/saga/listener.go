package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ecommerce/payment-service/internal/dto"
	"github.com/ecommerce/payment-service/internal/model"
	"github.com/ecommerce/payment-service/internal/outbox"
	"github.com/ecommerce/payment-service/internal/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

const (
	DefaultMaxAttempts  = 3
	DefaultInitialDelay = 500 * time.Millisecond
	DefaultMultiplier   = 2.0
	DefaultMaxDelay     = 4 * time.Second
)

// MessageReader is the subset of *kafka.Reader used by PaymentSagaListener.
type MessageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

// DLTWriter publishes failed messages to the dead-letter topic.
type DLTWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Options configures PaymentSagaListener.
type Options struct {
	Brokers                []string
	GroupID                string
	InventoryReservedTopic string
	PaymentCompletedTopic  string
	PaymentFailedTopic     string
	DB                     *gorm.DB
	PaymentService         *service.PaymentService
	OutboxWriter           *outbox.OutboxWriter
	Tracer                 trace.Tracer
	LagGauge               *prometheus.GaugeVec
	Logger                 *slog.Logger
	MaxAttempts            int
	InitialDelay           time.Duration
	Multiplier             float64
	MaxDelay               time.Duration
	SleepFn                func(ctx context.Context, d time.Duration) error
	DLTWriter              DLTWriter
	ReaderBuilder          func() MessageReader
}

// DLTTopicName returns "<topic>.<group>.DLT".
func DLTTopicName(topic, group string) string {
	return topic + "." + group + ".DLT"
}

// PaymentSagaListener consumes ecommerce.inventory.reserved, runs idempotent payment
// inside a DB transaction, and writes PaymentCompleted or PaymentFailed to outbox_events.
type PaymentSagaListener struct {
	brokers        []string
	groupID        string
	topic          string
	dltTopic       string
	completedTopic string
	failedTopic    string
	db             *gorm.DB
	paymentSvc     *service.PaymentService
	outboxWriter   *outbox.OutboxWriter
	tracer         trace.Tracer
	lagGauge       *prometheus.GaugeVec
	logger         *slog.Logger
	maxAttempts    int
	initialDelay   time.Duration
	multiplier     float64
	maxDelay       time.Duration
	sleepFn        func(ctx context.Context, d time.Duration) error
	dltWriter      DLTWriter
	reader         MessageReader
}

func NewPaymentSagaListener(opts Options) *PaymentSagaListener {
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
		tracer = otel.Tracer("payment-service")
	}
	outboxWriter := opts.OutboxWriter
	if outboxWriter == nil {
		outboxWriter = outbox.NewOutboxWriter(logger)
	}

	dltTopic := DLTTopicName(opts.InventoryReservedTopic, opts.GroupID)
	dltWriter := opts.DLTWriter
	if dltWriter == nil {
		// IMPORTANT: leave Topic empty because kafka.Message.Topic is set per message!
		dltWriter = &kafka.Writer{
			Addr:                   kafka.TCP(opts.Brokers...),
			Balancer:               &fixedPartitionBalancer{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: false,
		}
	}

	var reader MessageReader
	if opts.ReaderBuilder != nil {
		reader = opts.ReaderBuilder()
	} else {
		reader = kafka.NewReader(kafka.ReaderConfig{
			Brokers:        opts.Brokers,
			GroupID:        opts.GroupID,
			Topic:          opts.InventoryReservedTopic,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0, // manual commit per record
			MinBytes:       1,
			MaxBytes:       10e6,
		})
	}

	return &PaymentSagaListener{
		brokers:        opts.Brokers,
		groupID:        opts.GroupID,
		topic:          opts.InventoryReservedTopic,
		dltTopic:       dltTopic,
		completedTopic: opts.PaymentCompletedTopic,
		failedTopic:    opts.PaymentFailedTopic,
		db:             opts.DB,
		paymentSvc:     opts.PaymentService,
		outboxWriter:   outboxWriter,
		tracer:         tracer,
		lagGauge:       opts.LagGauge,
		logger:         logger,
		maxAttempts:    maxAttempts,
		initialDelay:   initialDelay,
		multiplier:     mult,
		maxDelay:       maxDelay,
		sleepFn:        sleepFn,
		dltWriter:      dltWriter,
		reader:         reader,
	}
}

// Run consumes messages until ctx is cancelled, then closes the reader and DLT writer.
func (l *PaymentSagaListener) Run(ctx context.Context) error {
	defer func() {
		if err := l.reader.Close(); err != nil {
			l.logger.Warn("kafka reader close failed", "err", err)
		}
		if err := l.dltWriter.Close(); err != nil {
			l.logger.Warn("kafka dlt writer close failed", "err", err)
		}
	}()

	l.logger.Info("payment saga listener started",
		"topic", l.topic,
		"group", l.groupID,
		"dltTopic", l.dltTopic,
		"brokers", l.brokers,
	)

	for {
		msg, err := l.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				l.logger.Info("payment saga listener stopping on context cancel")
				return nil
			}
			l.logger.Warn("kafka fetch failed, retrying", "topic", l.topic, "err", err)
			if sErr := l.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return nil
			}
			continue
		}

		l.updateLagGauge()
		if err := l.HandleMessage(ctx, msg); err != nil {
			l.logger.Error("failed to handle message and could not commit/dead-letter; not committing offset",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"err", err,
			)
			if sErr := l.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return nil
			}
			continue
		}
	}
}

// HandleMessage processes a single InventoryReserved Kafka record.
func (l *PaymentSagaListener) HandleMessage(parentCtx context.Context, msg kafka.Message) error {
	carrier := headerMapCarrier(msg.Headers)
	ctx := otel.GetTextMapPropagator().Extract(parentCtx, carrier)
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

	var event dto.InventoryReservedEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid JSON")
		l.logger.Warn("non-retryable invalid JSON; routing directly to DLT",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", err)
		return l.sendToDLTAndCommit(ctx, msg, err)
	}
	if strings.TrimSpace(event.OrderKey) == "" {
		err := fmt.Errorf("%w: orderKey is blank", service.ErrInvalidArgument)
		span.RecordError(err)
		span.SetStatus(codes.Error, "blank orderKey")
		return l.sendToDLTAndCommit(ctx, msg, err)
	}
	if event.Amount.LessThanOrEqual(decimal.Zero) {
		err := fmt.Errorf("%w: amount must be > 0", service.ErrInvalidArgument)
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid amount")
		return l.sendToDLTAndCommit(ctx, msg, err)
	}

	var lastErr error
	delay := l.initialDelay
	for attempt := 1; attempt <= l.maxAttempts; attempt++ {
		err := l.processEvent(ctx, event)
		if err == nil {
			if commitErr := l.reader.CommitMessages(ctx, msg); commitErr != nil {
				span.RecordError(commitErr)
				return fmt.Errorf("commit offset %d after processing: %w", msg.Offset, commitErr)
			}
			return nil
		}
		lastErr = err

		if isNonRetryable(err) {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			l.logger.Warn("non-retryable error; routing directly to DLT",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", err)
			return l.sendToDLTAndCommit(ctx, msg, err)
		}

		l.logger.Warn("attempt failed for InventoryReserved message",
			"attempt", attempt,
			"maxAttempts", l.maxAttempts,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"orderKey", event.OrderKey,
			"err", err,
		)
		if attempt == l.maxAttempts {
			break
		}
		if sErr := l.sleepFn(ctx, delay); sErr != nil {
			return sErr
		}
		nextDelay := time.Duration(float64(delay) * l.multiplier)
		if nextDelay > l.maxDelay {
			nextDelay = l.maxDelay
		}
		delay = nextDelay
	}

	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "exhausted retries")
	return l.sendToDLTAndCommit(ctx, msg, lastErr)
}

func (l *PaymentSagaListener) processEvent(ctx context.Context, event dto.InventoryReservedEvent) error {
	return l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := l.paymentSvc.PayInTx(ctx, tx, service.PayInput{
			OrderKey:     event.OrderKey,
			Sequential:   1,
			Method:       model.MethodCreditCard,
			Installments: 1,
			Amount:       event.Amount,
		})
		if err != nil {
			return err
		}

		now := time.Now().UTC()
		if payment.Status == model.StatusCaptured {
			payload := dto.PaymentCompletedEvent{
				OrderKey:   payment.OrderKey,
				PaymentID:  payment.ID,
				Amount:     payment.Amount,
				OccurredAt: now,
			}
			_, err = l.outboxWriter.Append(ctx, tx, "Payment", payment.OrderKey, "PaymentCompleted", l.completedTopic, payload)
			return err
		}

		// DECLINED: emit PaymentFailed and do NOT return an error (business decline is not a retryable fault).
		reason := "Declined"
		if payment.FailureReason != nil && strings.TrimSpace(*payment.FailureReason) != "" {
			reason = *payment.FailureReason
		}
		payload := dto.PaymentFailedEvent{
			OrderKey:   payment.OrderKey,
			Reason:     reason,
			OccurredAt: now,
		}
		_, err = l.outboxWriter.Append(ctx, tx, "Payment", payment.OrderKey, "PaymentFailed", l.failedTopic, payload)
		return err
	})
}

func (l *PaymentSagaListener) sendToDLTAndCommit(ctx context.Context, msg kafka.Message, cause error) error {
	dltMsg := BuildDLTMessage(l.dltTopic, msg, cause)
	if err := l.dltWriter.WriteMessages(ctx, dltMsg); err != nil {
		return fmt.Errorf("write DLT %s partition %d: %w", l.dltTopic, msg.Partition, err)
	}
	if err := l.reader.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("commit offset %d after DLT: %w", msg.Offset, err)
	}
	l.logger.Warn("routed message to DLT",
		"dltTopic", l.dltTopic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"error", cause.Error(),
	)
	return nil
}

// BuildDLTMessage constructs a same-partition DLT record preserving original key, value, and headers.
func BuildDLTMessage(dltTopic string, orig kafka.Message, cause error) kafka.Message {
	headers := make([]kafka.Header, 0, len(orig.Headers)+2)
	for _, h := range orig.Headers {
		if strings.EqualFold(h.Key, "dlt-error") || strings.EqualFold(h.Key, "dlt-original-topic") {
			continue
		}
		headers = append(headers, h)
	}
	errStr := "unknown error"
	if cause != nil {
		errStr = cause.Error()
	}
	headers = append(headers,
		kafka.Header{Key: "dlt-error", Value: []byte(errStr)},
		kafka.Header{Key: "dlt-original-topic", Value: []byte(orig.Topic)},
	)
	return kafka.Message{
		Topic:     dltTopic,
		Partition: orig.Partition,
		Key:       orig.Key,
		Value:     orig.Value,
		Headers:   headers,
	}
}

func (l *PaymentSagaListener) updateLagGauge() {
	if l.lagGauge == nil {
		return
	}
	stats := l.reader.Stats()
	l.lagGauge.WithLabelValues(l.groupID, l.topic).Set(float64(stats.Lag))
}

func isNonRetryable(err error) bool {
	if errors.Is(err, service.ErrInvalidArgument) {
		return true
	}
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	return errors.As(err, &syntaxErr) || errors.As(err, &typeErr)
}

func headerMapCarrier(headers []kafka.Header) propagation.MapCarrier {
	m := propagation.MapCarrier{}
	for _, h := range headers {
		m[strings.ToLower(h.Key)] = string(h.Value)
	}
	return m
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

// fixedPartitionBalancer preserves msg.Partition when valid, ensuring DLT writes land on the same partition.
type fixedPartitionBalancer struct {
	fallback kafka.LeastBytes
}

func (b *fixedPartitionBalancer) Balance(msg kafka.Message, partitions ...int) int {
	for _, p := range partitions {
		if p == msg.Partition {
			return p
		}
	}
	return b.fallback.Balance(msg, partitions...)
}
