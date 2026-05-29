package topicregistry

import "errors"

// ErrTopicExists is returned when creating a topic that already exists in Kafka.
var ErrTopicExists = errors.New("topicregistry: kafka topic already exists")
