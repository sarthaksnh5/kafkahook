package consumer

// ConsumerConfig holds Kafka reader settings for a single consumer instance.
type ConsumerConfig struct {
	Brokers []string
	Topic   string
	GroupID string
	// Partition, when set, pins the reader to a single partition (standalone mode).
	Partition *int
}
