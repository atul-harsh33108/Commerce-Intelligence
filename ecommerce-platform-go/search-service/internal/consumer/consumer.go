package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/ecommerce/search-service/internal/es"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	DefaultMaxAttempts  = 3
	DefaultInitialDelay = 500 * time.Millisecond
	DefaultMultiplier   = 2.0
	DefaultMaxDelay     = 4 * time.Second
	DefaultPartitions   = 3
	DefaultReplication  = 1
)

// Indexer abstracts indexing a decoded ProductUpdated event.
type Indexer interface {
	Index(ctx context.Context, indexName string, event es.ProductUpdated) error
}

// DLTWriter publishes failed messages to the dead-letter topic.
type DLTWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Options configures the Kafka ProductUpdated consumer.
type Options struct {
	Brokers       []string
	Topic         string
	GroupID       string
	IndexName     string
	Indexer       Indexer
	Tracer        trace.Tracer
	LagGauge      *prometheus.GaugeVec
	Logger        *slog.Logger
	MaxAttempts   int
	InitialDelay  time.Duration
	Multiplier    float64
	MaxDelay      time.Duration
	SleepFn       func(ctx context.Context, d time.Duration) error
	DLTWriter     DLTWriter
	ReaderBuilder func() MessageReader
}

// MessageReader is the subset of *kafka.Reader used by Consumer (injectable for tests).
type MessageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

// EnsureTopics creates each topic with 3 partitions and RF 1 if it does not already exist.
func EnsureTopics(ctx context.Context, brokers []string, topics ...string) error {
	if len(brokers) == 0 {
		return errors.New("at least one Kafka broker is required")
	}
	if len(topics) == 0 {
		return nil
	}

	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	var conn *kafka.Conn
	var err error
	for _, b := range brokers {
		conn, err = dialer.DialContext(ctx, "tcp", b)
		if err == nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("connect to kafka broker for topic creation: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("lookup kafka controller: %w", err)
	}

	ctrlAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	ctrlConn, err := dialer.DialContext(ctx, "tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("connect to kafka controller %s: %w", ctrlAddr, err)
	}
	defer ctrlConn.Close()

	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		if strings.TrimSpace(t) == "" {
			continue
		}
		configs = append(configs, kafka.TopicConfig{
			Topic:             t,
			NumPartitions:     DefaultPartitions,
			ReplicationFactor: DefaultReplication,
		})
	}
	if len(configs) == 0 {
		return nil
	}

	err = ctrlConn.CreateTopics(configs...)
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		return fmt.Errorf("create kafka topics %v: %w", topics, err)
	}
	return nil
}

// DLTTopicName returns "<topic>.<group>.DLT".
func DLTTopicName(topic, group string) string {
	return topic + "." + group + ".DLT"
}

// Consumer consumes ProductUpdated messages from Kafka, indexes them into Elasticsearch,
// retries transient failures, and routes non-retryable or exhausted messages to a same-partition DLT.
type Consumer struct {
	brokers      []string
	topic        string
	dltTopic     string
	groupID      string
	indexName    string
	indexer      Indexer
	tracer       trace.Tracer
	lagGauge     *prometheus.GaugeVec
	logger       *slog.Logger
	maxAttempts  int
	initialDelay time.Duration
	multiplier   float64
	maxDelay     time.Duration
	sleepFn      func(ctx context.Context, d time.Duration) error
	dltWriter    DLTWriter
	reader       MessageReader
}

// New constructs a Kafka Consumer.
func New(opts Options) *Consumer {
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
		tracer = otel.Tracer("search-service")
	}

	dltTopic := DLTTopicName(opts.Topic, opts.GroupID)
	dltWriter := opts.DLTWriter
	if dltWriter == nil {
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
			Topic:          opts.Topic,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0, // manual commit per record
			MinBytes:       1,
			MaxBytes:       10e6,
		})
	}

	return &Consumer{
		brokers:      opts.Brokers,
		topic:        opts.Topic,
		dltTopic:     dltTopic,
		groupID:      opts.GroupID,
		indexName:    opts.IndexName,
		indexer:      opts.Indexer,
		tracer:       tracer,
		lagGauge:     opts.LagGauge,
		logger:       logger,
		maxAttempts:  maxAttempts,
		initialDelay: initialDelay,
		multiplier:   mult,
		maxDelay:     maxDelay,
		sleepFn:      sleepFn,
		dltWriter:    dltWriter,
		reader:       reader,
	}
}

// Run consumes messages until ctx is cancelled, then closes the reader and DLT writer.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		if err := c.reader.Close(); err != nil {
			c.logger.Warn("kafka reader close failed", "err", err)
		}
		if err := c.dltWriter.Close(); err != nil {
			c.logger.Warn("kafka dlt writer close failed", "err", err)
		}
	}()

	c.logger.Info("kafka consumer started",
		"topic", c.topic,
		"group", c.groupID,
		"dltTopic", c.dltTopic,
		"brokers", c.brokers,
	)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.logger.Info("kafka consumer stopping on context cancel")
				return nil
			}
			c.logger.Warn("kafka fetch failed, retrying", "topic", c.topic, "err", err)
			if sErr := c.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return nil
			}
			continue
		}

		c.updateLagGauge()
		if err := c.HandleMessage(ctx, msg); err != nil {
			c.logger.Error("failed to handle message and could not commit/dead-letter; not committing offset",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"err", err,
			)
			if sErr := c.sleepFn(ctx, 500*time.Millisecond); sErr != nil {
				return nil
			}
			continue
		}
	}
}

// HandleMessage processes a single Kafka record: extracts traceparent, decodes JSON,
// retries transient indexing errors, sends poison/exhausted messages to same-partition DLT,
// and commits the offset only after indexing OR DLT write succeeds.
func (c *Consumer) HandleMessage(parentCtx context.Context, msg kafka.Message) error {
	carrier := headerMapCarrier(msg.Headers)
	ctx := otel.GetTextMapPropagator().Extract(parentCtx, carrier)
	ctx, span := c.tracer.Start(ctx, "consumer process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.Int("messaging.kafka.partition", msg.Partition),
			attribute.Int64("messaging.kafka.offset", msg.Offset),
		),
	)
	defer span.End()

	var event es.ProductUpdated
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid JSON")
		c.logger.Warn("non-retryable invalid JSON; routing directly to DLT",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", err)
		return c.sendToDLTAndCommit(ctx, msg, err)
	}
	if strings.TrimSpace(event.ProductKey) == "" {
		err := fmt.Errorf("%w: productKey is blank", es.ErrInvalidEvent)
		span.RecordError(err)
		span.SetStatus(codes.Error, "blank productKey")
		c.logger.Warn("non-retryable blank productKey; routing directly to DLT",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
		return c.sendToDLTAndCommit(ctx, msg, err)
	}

	var lastErr error
	delay := c.initialDelay
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		err := c.indexer.Index(ctx, c.indexName, event)
		if err == nil {
			if commitErr := c.reader.CommitMessages(ctx, msg); commitErr != nil {
				span.RecordError(commitErr)
				return fmt.Errorf("commit offset %d after index: %w", msg.Offset, commitErr)
			}
			return nil
		}
		lastErr = err

		if isNonRetryable(err) {
			c.logger.Warn("non-retryable indexing error; routing directly to DLT",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "err", err)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return c.sendToDLTAndCommit(ctx, msg, err)
		}

		c.logger.Warn("attempt failed for kafka message",
			"attempt", attempt,
			"maxAttempts", c.maxAttempts,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"err", err,
		)
		if attempt == c.maxAttempts {
			break
		}
		if sErr := c.sleepFn(ctx, delay); sErr != nil {
			return sErr
		}
		nextDelay := time.Duration(float64(delay) * c.multiplier)
		if nextDelay > c.maxDelay {
			nextDelay = c.maxDelay
		}
		delay = nextDelay
	}

	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "exhausted retries")
	return c.sendToDLTAndCommit(ctx, msg, lastErr)
}

func (c *Consumer) sendToDLTAndCommit(ctx context.Context, msg kafka.Message, cause error) error {
	dltMsg := BuildDLTMessage(c.dltTopic, msg, cause)
	if err := c.dltWriter.WriteMessages(ctx, dltMsg); err != nil {
		return fmt.Errorf("write DLT %s partition %d: %w", c.dltTopic, msg.Partition, err)
	}
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("commit offset %d after DLT: %w", msg.Offset, err)
	}
	c.logger.Warn("routed message to DLT",
		"dltTopic", c.dltTopic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"error", cause.Error(),
	)
	return nil
}

// BuildDLTMessage constructs a same-partition DLT record preserving original key, value, and headers
// and attaching diagnostic dlt-error and dlt-original-topic headers.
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

func (c *Consumer) updateLagGauge() {
	if c.lagGauge == nil {
		return
	}
	stats := c.reader.Stats()
	c.lagGauge.WithLabelValues(c.groupID, c.topic).Set(float64(stats.Lag))
}

func isNonRetryable(err error) bool {
	if errors.Is(err, es.ErrInvalidEvent) {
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
