package kafkaadmin

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsRetryableKafkaError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		retryable bool
	}{
		{name: "leader not available", err: errors.New("Leader Not Available"), retryable: true},
		{name: "not leader", err: errors.New("Not Leader For Partition"), retryable: true},
		{name: "unknown topic", err: errors.New("Unknown Topic Or Partition"), retryable: false},
		{name: "nil", err: nil, retryable: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.retryable, isRetryableKafkaError(tt.err))
		})
	}
}
