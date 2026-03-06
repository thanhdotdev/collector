package service

import (
	"collector-core/internal/domain"
	"collector-core/internal/infra/config"
	"collector-core/internal/infra/metrics"
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// IngestionService buffers data in memory và bulk INSERT vào DB khi:
//   - Đủ batchSize records (giống Kafka max.poll.records)
//   - Hoặc batchTimeout hết hạn (giống Kafka fetch.max.wait.ms)
//
// Khi shutdown: gọi Flush() để đẩy toàn bộ buffer còn lại xuống DB.
type IngestionService struct {
	repo         domain.IngestionRepository
	mu           sync.Mutex
	buffer       []*domain.IngestionEntry
	flushCh      chan struct{} // trigger flush khi đủ batchSize
	batchSize    int
	batchTimeout time.Duration
}

func NewIngestionService(repo domain.IngestionRepository, cfg config.IngestConfig) *IngestionService {
	return &IngestionService{
		repo:         repo,
		buffer:       make([]*domain.IngestionEntry, 0, cfg.BatchSize),
		flushCh:      make(chan struct{}, 1), // buffered: không block nếu đã có trigger chờ
		batchSize:    cfg.BatchSize,
		batchTimeout: cfg.BatchTimeout,
	}
}

// ReceiveData ghi vào buffer RAM, không ghi DB ngay.
// Nếu buffer đủ batchSize, trigger flush.
func (s *IngestionService) ReceiveData(_ context.Context, projectID, source, resType string, data []byte) error {
	entry := &domain.IngestionEntry{
		ProjectID:    projectID,
		Source:       source,
		ResourceType: resType,
		RawContent:   data,
		Status:       domain.StatusPending,
	}

	s.mu.Lock()
	s.buffer = append(s.buffer, entry)
	bufferSize := len(s.buffer)
	shouldFlush := bufferSize >= s.batchSize
	s.mu.Unlock()

	metrics.IngestBufferSize.Set(float64(bufferSize))

	if shouldFlush {
		// Non-blocking: nếu đã có trigger chờ thì bỏ qua, tránh channel block
		select {
		case s.flushCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// Start chạy vòng lặp batch trigger — gọi trong goroutine.
func (s *IngestionService) Start(ctx context.Context) {
	timer := time.NewTimer(s.batchTimeout)
	defer timer.Stop()

	for {
		select {
		case <-s.flushCh:
			// Điều kiện 1: đủ batchSize
			s.doFlush(context.Background())
			// Reset timer sau mỗi lần flush để không flush 2 lần liên tiếp
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(s.batchTimeout)

		case <-timer.C:
			// Điều kiện 2: timeout hết, flush dù buffer chưa đủ
			s.doFlush(context.Background())
			timer.Reset(s.batchTimeout)

		case <-ctx.Done():
			return
		}
	}
}

// Flush đẩy toàn bộ buffer còn lại xuống DB — gọi khi graceful shutdown.
func (s *IngestionService) Flush(ctx context.Context) {
	s.doFlush(ctx)
}

// doFlush lấy buffer hiện tại, giải phóng mu ngay, rồi bulk INSERT xuống DB.
// Nếu INSERT thất bại, đưa data trở lại buffer để không mất.
func (s *IngestionService) doFlush(ctx context.Context) {
	s.mu.Lock()
	if len(s.buffer) == 0 {
		s.mu.Unlock()
		return
	}
	toFlush := s.buffer
	s.buffer = make([]*domain.IngestionEntry, 0, s.batchSize)
	metrics.IngestBufferSize.Set(0)
	s.mu.Unlock()

	timer := prometheus.NewTimer(metrics.IngestFlushDuration)
	defer timer.ObserveDuration()

	// Bulk INSERT — không giữ mutex trong lúc ghi DB
	if err := s.repo.SaveBatch(ctx, toFlush); err != nil {
		// Fallback: đưa data trở lại buffer, tránh data loss khi DB tạm thời down
		s.mu.Lock()
		s.buffer = append(toFlush, s.buffer...)
		metrics.IngestBufferSize.Set(float64(len(s.buffer)))
		s.mu.Unlock()
	} else {
		metrics.IngestFlushTotal.Inc()
	}
}
