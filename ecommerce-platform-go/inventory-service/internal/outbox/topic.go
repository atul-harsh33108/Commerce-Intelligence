package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// EnsureTopics creates each topic on Kafka (with numPartitions and replicationFactor) via the
// cluster controller if it does not already exist. KAFKA_AUTO_CREATE_TOPICS_ENABLE=false.
func EnsureTopics(ctx context.Context, brokers []string, topics []string, numPartitions, replicationFactor int, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	if len(brokers) == 0 {
		return errors.New("at least one kafka broker is required")
	}
	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			configs = append(configs, kafka.TopicConfig{
				Topic:             trimmed,
				NumPartitions:     numPartitions,
				ReplicationFactor: replicationFactor,
			})
		}
	}
	if len(configs) == 0 {
		return nil
	}

	dialer := &kafka.Dialer{
		Timeout:   5 * time.Second,
		DualStack: true,
	}

	var conn *kafka.Conn
	var err error
	for _, broker := range brokers {
		conn, err = dialer.DialContext(ctx, "tcp", broker)
		if err == nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("dial kafka brokers %v: %w", brokers, err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("fetch kafka controller: %w", err)
	}

	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	ctrlConn, err := dialer.DialContext(ctx, "tcp", controllerAddr)
	if err != nil {
		return fmt.Errorf("dial kafka controller %s: %w", controllerAddr, err)
	}
	defer ctrlConn.Close()

	// Create topics individually so one existing topic doesn't mask issues with another.
	created := make([]string, 0, len(configs))
	for _, tc := range configs {
		err = ctrlConn.CreateTopics(tc)
		if err != nil {
			if errors.Is(err, kafka.TopicAlreadyExists) || strings.Contains(strings.ToLower(err.Error()), "already exists") {
				continue
			}
			return fmt.Errorf("create kafka topic %s: %w", tc.Topic, err)
		}
		created = append(created, tc.Topic)
		logger.Info("ensured kafka topic", "topic", tc.Topic, "partitions", numPartitions, "replicationFactor", replicationFactor)
	}

	// Wait briefly for newly created topic metadata to propagate across the broker.
	for _, topic := range created {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			parts, pErr := conn.ReadPartitions(topic)
			if pErr == nil && len(parts) >= numPartitions {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return nil
}
