package mocks

import (
	"context"

	"github.com/kafkahook/engine/internal/models"
	"github.com/stretchr/testify/mock"
)

// MockDeliveryWorker is a testify mock for delivery worker operations used in tests.
type MockDeliveryWorker struct {
	mock.Mock
}

// Run mocks the delivery worker run loop.
func (m *MockDeliveryWorker) Run(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// Deliver mocks a single webhook delivery attempt.
func (m *MockDeliveryWorker) Deliver(ctx context.Context, msg models.WebhookMessage) error {
	args := m.Called(ctx, msg)
	return args.Error(0)
}
