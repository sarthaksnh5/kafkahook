package delivery

import (
	"context"
	"net/http"
	"sync"

	"github.com/kafkahook/engine/internal/store"
	"go.uber.org/zap"
)

// Pool runs a dynamic number of delivery workers against a shared inbound channel.
type Pool struct {
	store     store.Store
	scheduler RetryScheduler
	logger    *zap.Logger
	client    *http.Client
	in        <-chan DeliveryMessage

	mu           sync.Mutex
	workerCancel context.CancelFunc
	workerWG     sync.WaitGroup
	workerCount  int
}

// NewPool creates a delivery worker pool.
func NewPool(s store.Store, sched RetryScheduler, l *zap.Logger, in <-chan DeliveryMessage) *Pool {
	return &Pool{
		store:     s,
		scheduler: sched,
		logger:    l,
		client: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
		in: in,
	}
}

// Resize adjusts the number of concurrent delivery workers.
func (p *Pool) Resize(ctx context.Context, count int) {
	if count < 1 {
		count = 1
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.workerCancel != nil {
		p.workerCancel()
		p.workerWG.Wait()
	}

	workerCtx, cancel := context.WithCancel(ctx)
	p.workerCancel = cancel
	p.workerCount = count

	worker := &Worker{
		store:     p.store,
		scheduler: p.scheduler,
		client:    p.client,
		logger:    p.logger,
	}

	for i := 0; i < count; i++ {
		p.workerWG.Add(1)
		go func() {
			defer p.workerWG.Done()
			for {
				select {
				case <-workerCtx.Done():
					return
				case msg, ok := <-p.in:
					if !ok {
						return
					}
					worker.processMessage(workerCtx, msg)
				}
			}
		}()
	}

	p.logger.Info("delivery pool resized", zap.Int("workers", count))
}

// Stop shuts down all delivery workers.
func (p *Pool) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.workerCancel != nil {
		p.workerCancel()
		p.workerWG.Wait()
		p.workerCancel = nil
	}
}

// WorkerCount returns the active worker goroutine count.
func (p *Pool) WorkerCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.workerCount
}
