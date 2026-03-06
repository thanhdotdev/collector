package service

import (
	"collector-core/internal/domain"
	"collector-core/internal/infra/config"
	"collector-core/internal/infra/metrics"
	"context"
	"sync"
	"time"
)

type DataProcessor interface {
	ResourceType() string
	Process(ctx context.Context, data []byte) error
}

type WorkerPool struct {
	repo       domain.IngestionRepository
	processors map[string]DataProcessor
	jobChan    chan domain.IngestionEntry
	cfg        config.WorkerConfig
}

func NewWorkerPool(repo domain.IngestionRepository, cfg config.WorkerConfig) *WorkerPool {
	return &WorkerPool{
		repo:       repo,
		processors: make(map[string]DataProcessor),
		jobChan:    make(chan domain.IngestionEntry, cfg.JobBuffer),
		cfg:        cfg,
	}
}

func (wp *WorkerPool) Register(p DataProcessor) {
	wp.processors[p.ResourceType()] = p
}

// Start chạy WorkerPool: poll DB theo PollInterval và đẩy jobs vào workers.
func (wp *WorkerPool) Start(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 0; i < wp.cfg.NumWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wp.worker()
		}()
	}

	ticker := time.NewTicker(wp.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			entries, _ := wp.repo.FetchPending(ctx, wp.cfg.JobBuffer, wp.cfg.MaxRetry)
			for _, entry := range entries {
				wp.jobChan <- entry
			}
			metrics.WorkerQueueDepth.Set(float64(len(wp.jobChan)))
		case <-ctx.Done():
			close(wp.jobChan)
			wg.Wait()
			return
		}
	}
}

func (wp *WorkerPool) worker() {
	for entry := range wp.jobChan {
		wp.processEntry(context.Background(), entry)
	}
}

func (wp *WorkerPool) processEntry(ctx context.Context, entry domain.IngestionEntry) {
	wp.repo.UpdateStatus(ctx, entry.ID, domain.StatusProcessing, "")

	processor, ok := wp.processors[entry.ResourceType]
	if !ok {
		// Không có processor → tăng retry, nếu hết lần → đánh dấu failed
		wp.handleFailure(ctx, entry, "no processor found for resource_type: "+entry.ResourceType)
		return
	}

	if err := processor.Process(ctx, entry.RawContent); err != nil {
		wp.handleFailure(ctx, entry, err.Error())
		return
	}

	wp.repo.UpdateStatus(ctx, entry.ID, domain.StatusCompleted, "")
	metrics.WorkerProcessedTotal.WithLabelValues("completed", entry.ResourceType).Inc()
}

// handleFailure: nếu còn lượt retry → tăng retry_count và đặt lại pending.
// Nếu đã hết lượt retry → đánh dấu failed vĩnh viễn.
func (wp *WorkerPool) handleFailure(ctx context.Context, entry domain.IngestionEntry, reason string) {
	nextRetry := entry.RetryCount + 1

	if nextRetry < wp.cfg.MaxRetry {
		// Còn lượt retry → đặt lại pending để lần poll sau thử lại
		wp.repo.IncrementRetry(ctx, entry.ID)
		metrics.WorkerProcessedTotal.WithLabelValues("retry", entry.ResourceType).Inc()
		return
	}

	// Hết lượt retry → chuyển sang DLQ
	_ = wp.repo.MoveToDLQ(ctx, &entry, reason)
	metrics.WorkerProcessedTotal.WithLabelValues("failed", entry.ResourceType).Inc()
}
