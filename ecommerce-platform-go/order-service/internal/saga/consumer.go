package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	retryInitial     = 500 * time.Millisecond
	retryMultiplier  = 2.0
	retryMaxInterval = 4000 * time.Millisecond
	retryMaxAttempts = 3
)

// ConsumerGroup runs Kafka readers for all four saga reply topics with manual commit,
// bounded retry backoff, W3C traceparent extraction, and DLT publishing.
type ConsumerGroup struct {
	brokers   []string
	groupID   string
	topics    config.KafkaTopics
	saga      *OrderSaga
	dltWriter *kafka.Writer
	tracer    trace.Tracer
	lagFn     func(topic string, lag int64)
	logger    *slog.Logger

	readers []*kafka.Reader
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

type ConsumerOptions struct {
	Brokers []string
	GroupID string
	Topics  config.KafkaTopics
	Saga    *OrderSaga
	Tracer  trace.Tracer
	LagFn   func(topic string, lag int64)
	Logger  *slog.Logger
}

func NewConsumerGroup(opts ConsumerOptions) *ConsumerGroup {
	tracer := opts.Tracer
	if tracer == nil {
		tracer = otel.Tracer("order-service")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	// CRITICAL kafka-go rule: Topic is intentionally EMPTY because DLT messages set kafka.Message.Topic.
	dltWriter := &kafka.Writer{
		Addr:                   kafka.TCP(opts.Brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		MaxAttempts:            3,
		WriteTimeout:           10 * time.Second,
		BatchSize:              1,
		Async:                  false,
		AllowAutoTopicCreation: false,
	}
	return &ConsumerGroup{
		brokers:   opts.Brokers,
		groupID:   opts.GroupID,
		topics:    opts.Topics,
		saga:      opts.Saga,
		dltWriter: dltWriter,
		tracer:    tracer,
		lagFn:     opts.LagFn,
		logger:    logger,
	}
}

func (c *ConsumerGroup) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel

	bindings := []struct {
		topic   string
		handler func(context.Context, []byte) error
	}{
		{
			topic: c.topics.InventoryReserved,
			handler: func(hctx context.Context, data []byte) error {
				var ev InventoryReservedEvent
				if err := json.Unmarshal(data, &ev); err != nil {
					return &nonRetryableError{err: err}
				}
				return c.saga.OnInventoryReserved(hctx, ev)
			},
		},
		{
			topic: c.topics.InventoryFailed,
			handler: func(hctx context.Context, data []byte) error {
				var ev InventoryFailedEvent
				if err := json.Unmarshal(data, &ev); err != nil {
					return &nonRetryableError{err: err}
				}
				return c.saga.OnInventoryFailed(hctx, ev)
			},
		},
		{
			topic: c.topics.PaymentCompleted,
			handler: func(hctx context.Context, data []byte) error {
				var ev PaymentCompletedEvent
				if err := json.Unmarshal(data, &ev); err != nil {
					return &nonRetryableError{err: err}
				}
				return c.saga.OnPaymentCompleted(hctx, ev)
			},
		},
		{
			topic: c.topics.PaymentFailed,
			handler: func(hctx context.Context, data []byte) error {
				var ev PaymentFailedEvent
				if err := json.Unmarshal(data, &ev); err != nil {
					return &nonRetryableError{err: err}
				}
				return c.saga.OnPaymentFailed(hctx, ev)
			},
		},
	}

	for _, b := range bindings {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        c.brokers,
			GroupID:        c.groupID,
			Topic:          b.topic,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0, // manual commit per record
			MinBytes:       1,
			MaxBytes:       10e6,
		})
		c.readers = append(c.readers, r)
		c.wg.Add(1)
		go c.runReader(ctx, r, b.topic, b.handler)
	}
}

func (c *ConsumerGroup) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	for _, r := range c.readers {
		_ = r.Close()
	}
	if c.dltWriter != nil {
		_ = c.dltWriter.Close()
	}
}

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

func (c *ConsumerGroup) runReader(ctx context.Context, r *kafka.Reader, topic string, handler func(context.Context, []byte) error) {
	defer c.wg.Done()
	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.logger.Warn("kafka fetch failed", "topic", topic, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		if c.lagFn != nil {
			stats := r.Stats()
			c.lagFn(topic, stats.Lag)
		}

		msgCtx := c.extractSpanContext(ctx, msg)
		msgCtx, span := c.tracer.Start(msgCtx, "kafka consume "+topic,
			trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(
				attribute.String("messaging.destination.name", topic),
				attribute.String("messaging.kafka.consumer.group", c.groupID),
				attribute.Int("messaging.kafka.partition", msg.Partition),
			),
		)

		procErr := c.processWithRetry(msgCtx, handler, msg.Value)
		span.End()

		if procErr != nil {
			c.logger.Error("sending message to DLT after failure",
				"topic", topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"err", procErr,
			)
			if dltErr := c.sendToDLT(ctx, topic, msg, procErr); dltErr != nil {
				c.logger.Error("failed to publish to DLT", "topic", topic, "err", dltErr)
				continue
			}
		}

		if err := r.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			c.logger.Warn("kafka commit failed", "topic", topic, "offset", msg.Offset, "err", err)
		}
	}
}

func (c *ConsumerGroup) processWithRetry(ctx context.Context, handler func(context.Context, []byte) error, value []byte) error {
	wait := retryInitial
	var lastErr error
	for attempt := 1; attempt <= retryMaxAttempts; attempt++ {
		lastErr = handler(ctx, value)
		if lastErr == nil {
			return nil
		}
		var nre *nonRetryableError
		if errors.As(lastErr, &nre) {
			return lastErr
		}
		if attempt == retryMaxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		next := time.Duration(float64(wait) * retryMultiplier)
		if next > retryMaxInterval {
			next = retryMaxInterval
		}
		wait = next
	}
	return lastErr
}

func (c *ConsumerGroup) sendToDLT(ctx context.Context, sourceTopic string, msg kafka.Message, cause error) error {
	dltTopic := fmt.Sprintf("%s.%s.DLT", sourceTopic, c.groupID)
	headers := append([]kafka.Header{}, msg.Headers...)
	headers = append(headers,
		kafka.Header{Key: "x-dlt-original-topic", Value: []byte(sourceTopic)},
		kafka.Header{Key: "x-dlt-error", Value: []byte(cause.Error())},
	)
	dltMsg := kafka.Message{
		Topic:     dltTopic,
		Partition: msg.Partition,
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   headers,
	}
	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.dltWriter.WriteMessages(sendCtx, dltMsg)
}

func (c *ConsumerGroup) extractSpanContext(ctx context.Context, msg kafka.Message) context.Context {
	for _, h := range msg.Headers {
		if h.Key == "traceparent" {
			tp := string(h.Value)
			if sc, ok := outbox.ParseTraceparent(&tp); ok {
				return trace.ContextWithRemoteSpanContext(ctx, sc)
			}
			break
		}
	}
	return ctx
}
