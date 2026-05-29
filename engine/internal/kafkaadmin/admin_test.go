package kafkaadmin

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsInternalTopic(t *testing.T) {
	tests := []struct {
		name     string
		topic    string
		internal bool
	}{
		{name: "consumer offsets internal", topic: "__consumer_offsets", internal: true},
		{name: "user topic", topic: "webhooks", internal: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.internal, isInternalTopic(tt.topic))
		})
	}
}
