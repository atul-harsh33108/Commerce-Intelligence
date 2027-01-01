package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// EnsureTopic creates topic on Kafka (with numPartitions and replicationFactor) via the
// cluster controller if it does not already exist. KAFKA_AUTO_CREATE_TOPICS_ENABLE=false.
func EnsureTopic(ctx context.Context, brokers []string, topic string, numPartitions, replicationFactor int, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	if len(brokers) == 0 || strings.TrimSpace(topic) == "" {
		return fmt.Errorf("brokers and topic are required")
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

	err = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return nil
		}
		return fmt.Errorf("create kafka topic %s: %w", topic, err)
	}

	logger.Info("ensured kafka topic", "topic", topic, "partitions", numPartitions, "replicationFactor", replicationFactor)
	return nil
}
