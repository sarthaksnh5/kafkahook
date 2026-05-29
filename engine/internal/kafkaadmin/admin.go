package kafkaadmin

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// TopicMetadata describes a Kafka topic discovered on the broker.
type TopicMetadata struct {
	Name              string `json:"name"`
	PartitionCount    int    `json:"partition_count"`
	ReplicationFactor int    `json:"replication_factor"`
}

// Client performs Kafka cluster admin operations.
type Client struct {
	brokers []string
}

// NewClient creates a Kafka admin client for the given broker addresses.
func NewClient(brokers []string) *Client {
	trimmed := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		if b := strings.TrimSpace(broker); b != "" {
			trimmed = append(trimmed, b)
		}
	}
	return &Client{brokers: trimmed}
}

// CreateTopic creates a Kafka topic with the given partition and replication settings.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions, replicationFactor int) error {
	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.CreateTopics(kafka.TopicConfig{
		Topic:             name,
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	}); err != nil {
		return fmt.Errorf("kafkaadmin.CreateTopic: %w", err)
	}

	meta, err := c.waitForTopicMetadata(ctx, name, partitions)
	if err != nil {
		_ = c.DeleteTopic(ctx, name)
		return err
	}
	if meta.PartitionCount != partitions {
		_ = c.DeleteTopic(ctx, name)
		return fmt.Errorf("kafkaadmin.CreateTopic: topic %q has %d partitions, expected %d", name, meta.PartitionCount, partitions)
	}

	return nil
}

// IncreasePartitions increases the partition count for an existing Kafka topic.
func (c *Client) IncreasePartitions(ctx context.Context, name string, totalPartitions int) error {
	if totalPartitions < 1 {
		return fmt.Errorf("kafkaadmin.IncreasePartitions: total partitions must be >= 1")
	}

	meta, err := c.describeTopic(ctx, name)
	if err != nil {
		return err
	}
	if totalPartitions <= meta.PartitionCount {
		return fmt.Errorf("kafkaadmin.IncreasePartitions: requested %d partitions, topic already has %d", totalPartitions, meta.PartitionCount)
	}

	addr, err := c.brokerAddr()
	if err != nil {
		return err
	}

	client := &kafka.Client{Addr: addr}
	res, err := client.CreatePartitions(ctx, &kafka.CreatePartitionsRequest{
		Addr: addr,
		Topics: []kafka.TopicPartitionsConfig{
			{Name: name, Count: int32(totalPartitions)},
		},
	})
	if err != nil {
		return fmt.Errorf("kafkaadmin.IncreasePartitions: %w", err)
	}
	if topicErr := res.Errors[name]; topicErr != nil {
		return fmt.Errorf("kafkaadmin.IncreasePartitions: %w", topicErr)
	}

	updated, err := c.waitForTopicMetadata(ctx, name, totalPartitions)
	if err != nil {
		return err
	}
	if updated.PartitionCount != totalPartitions {
		return fmt.Errorf("kafkaadmin.IncreasePartitions: topic %q has %d partitions, expected %d", name, updated.PartitionCount, totalPartitions)
	}

	return nil
}

// DeleteTopic removes a Kafka topic from the cluster.
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.DeleteTopics(name); err != nil {
		if isUnknownTopicError(err) {
			return nil
		}
		return fmt.Errorf("kafkaadmin.DeleteTopic: %w", err)
	}
	return nil
}

// TopicExists reports whether a Kafka topic exists.
func (c *Client) TopicExists(ctx context.Context, name string) (bool, error) {
	topics, err := c.ListTopics(ctx)
	if err != nil {
		return false, err
	}
	for _, topic := range topics {
		if topic.Name == name {
			return true, nil
		}
	}
	return false, nil
}

// ListTopics returns metadata for all user topics (excludes internal __* topics).
func (c *Client) ListTopics(ctx context.Context) ([]TopicMetadata, error) {
	var result []TopicMetadata
	err := retryKafka(ctx, "ListTopics", func() error {
		conn, err := c.dial(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()

		partitions, err := conn.ReadPartitions()
		if err != nil {
			return fmt.Errorf("kafkaadmin.ListTopics: read partitions: %w", err)
		}

		type agg struct {
			count int
			rf    int
		}
		topics := make(map[string]*agg)
		for _, p := range partitions {
			if isInternalTopic(p.Topic) {
				continue
			}
			entry, ok := topics[p.Topic]
			if !ok {
				entry = &agg{}
				topics[p.Topic] = entry
			}
			entry.count++
			if len(p.Replicas) > entry.rf {
				entry.rf = len(p.Replicas)
			}
		}

		result = make([]TopicMetadata, 0, len(topics))
		for name, entry := range topics {
			rf := entry.rf
			if rf < 1 {
				rf = 1
			}
			result = append(result, TopicMetadata{
				Name:              name,
				PartitionCount:    entry.count,
				ReplicationFactor: rf,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// BrokerCount returns the number of brokers reachable from the cluster.
func (c *Client) BrokerCount(ctx context.Context) (int, error) {
	conn, err := c.dial(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()

	brokers, err := conn.Brokers()
	if err != nil || len(brokers) == 0 {
		return 1, nil
	}
	return len(brokers), nil
}

func (c *Client) describeTopic(ctx context.Context, name string) (TopicMetadata, error) {
	var meta TopicMetadata
	err := retryKafka(ctx, "describeTopic", func() error {
		conn, err := c.dial(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()

		partitions, err := conn.ReadPartitions(name)
		if err != nil {
			return fmt.Errorf("kafkaadmin.describeTopic: %w", err)
		}
		if len(partitions) == 0 {
			return fmt.Errorf("kafkaadmin.describeTopic: topic %q does not exist", name)
		}

		rf := 1
		for _, p := range partitions {
			if len(p.Replicas) > rf {
				rf = len(p.Replicas)
			}
		}

		meta = TopicMetadata{
			Name:              name,
			PartitionCount:    len(partitions),
			ReplicationFactor: rf,
		}
		return nil
	})
	return meta, err
}

func (c *Client) waitForTopicMetadata(ctx context.Context, name string, expectedPartitions int) (TopicMetadata, error) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := c.describeTopic(ctx, name)
		if err == nil && meta.PartitionCount == expectedPartitions {
			return meta, nil
		}
		select {
		case <-ctx.Done():
			return TopicMetadata{}, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}

	meta, err := c.describeTopic(ctx, name)
	if err != nil {
		return TopicMetadata{}, fmt.Errorf("kafkaadmin.waitForTopicMetadata: %w", err)
	}
	return meta, nil
}

func (c *Client) dial(ctx context.Context) (*kafka.Conn, error) {
	if len(c.brokers) == 0 {
		return nil, fmt.Errorf("kafkaadmin.dial: no brokers configured")
	}
	conn, err := kafka.DialContext(ctx, "tcp", c.brokers[0])
	if err != nil {
		return nil, fmt.Errorf("kafkaadmin.dial: %w", err)
	}
	return conn, nil
}

func (c *Client) brokerAddr() (net.Addr, error) {
	if len(c.brokers) == 0 {
		return nil, fmt.Errorf("kafkaadmin.brokerAddr: no brokers configured")
	}

	host, port, err := net.SplitHostPort(c.brokers[0])
	if err != nil {
		return nil, fmt.Errorf("kafkaadmin.brokerAddr: %w", err)
	}

	return kafka.TCP(host, port), nil
}

func isInternalTopic(name string) bool {
	return strings.HasPrefix(name, "__")
}

func isUnknownTopicError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Unknown Topic") ||
		strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "Unknown Topic Or Partition")
}

func isRetryableKafkaError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Leader Not Available") ||
		strings.Contains(msg, "Not Leader For Partition") ||
		strings.Contains(msg, "Request Timed Out") ||
		strings.Contains(msg, "connection refused")
}

func retryKafka(ctx context.Context, op string, fn func() error) error {
	const maxAttempts = 8
	backoff := 250 * time.Millisecond

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = fn()
		if lastErr == nil {
			return nil
		}
		if !isRetryableKafkaError(lastErr) || attempt == maxAttempts {
			return lastErr
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
	}

	return fmt.Errorf("kafkaadmin.%s: %w", op, lastErr)
}
