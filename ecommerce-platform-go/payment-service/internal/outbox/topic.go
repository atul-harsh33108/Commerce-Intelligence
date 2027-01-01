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
func EnsureTopics(ctx context.Context, brokers []string, numPartitions, replicationFactor int, logger *slog.Logger, topics ...string) error {
	if logger == nil {
		logger = slog.Default()
	}
	if len(brokers) == 0 {
		return errors.New("at least one kafka broker is required")
	}
	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		trimmed := strings.TrimSpace(t)
		if trimmed == "" {
			continue
		}
		configs = append(configs, kafka.TopicConfig{
			Topic:             trimmed,
			NumPartitions:     numPartitions,
			ReplicationFactor: replicationFactor,
		})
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

	err = ctrlConn.CreateTopics(configs...)
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		return fmt.Errorf("create kafka topics %v: %w", topics, err)
	}

	for _, c := range configs {
		logger.Info("ensured kafka topic", "topic", c.Topic, "partitions", numPartitions, "replicationFactor", replicationFactor)
	}
	return nil
}
