package topicregistry

import (
	"testing"

	"github.com/kafkahook/engine/internal/models"
	"github.com/stretchr/testify/assert"
)

func TestTotalPartitions(t *testing.T) {
	tests := []struct {
		name     string
		configs  []models.TopicConfig
		expected int
	}{
		{
			name: "sums partition counts",
			configs: []models.TopicConfig{
				{PartitionCount: 3},
				{PartitionCount: 6},
			},
			expected: 9,
		},
		{
			name:     "empty",
			configs:  nil,
			expected: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, TotalPartitions(tt.configs))
		})
	}
}
