package runtime

import (
	"context"

	"github.com/kafkahook/engine/internal/consumer"
	"github.com/kafkahook/engine/internal/delivery"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/topicregistry"
)

// Controller coordinates consumer and delivery pool reloads.
type Controller struct {
	consumers     *consumer.Manager
	pool          *delivery.Pool
	workerMax     int
	rootCtx       context.Context
}

// NewController creates a runtime controller for consumers and delivery workers.
func NewController(rootCtx context.Context, consumers *consumer.Manager, pool *delivery.Pool, workerMax int) *Controller {
	return &Controller{
		consumers: consumers,
		pool:      pool,
		workerMax: workerMax,
		rootCtx:   rootCtx,
	}
}

// Reload applies topic configuration changes to consumers and the delivery pool.
func (c *Controller) Reload(ctx context.Context, configs []models.TopicConfig) error {
	if err := c.consumers.Reload(ctx, configs); err != nil {
		return err
	}

	workers := topicregistry.TotalPartitions(configs)
	if workers < 1 {
		workers = 1
	}
	if workers > c.workerMax {
		workers = c.workerMax
	}

	c.pool.Resize(c.rootCtx, workers)
	return nil
}
