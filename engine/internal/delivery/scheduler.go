package delivery

import (
	"context"

	"github.com/kafkahook/engine/internal/scheduler"
)

// RetryScheduler schedules a failed delivery for retry at a future time.
type RetryScheduler interface {
	Schedule(ctx context.Context, msg scheduler.ScheduledMessage) error
}
