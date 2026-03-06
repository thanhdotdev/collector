package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"collector-core/internal/domain"
	"collector-core/internal/infra/config"
	"collector-core/internal/service"

	"github.com/stretchr/testify/mock"
)

// ─── Mock Repository ───────────────────────────────────────────────────────

type MockRepo struct {
	mock.Mock
}

func (m *MockRepo) Save(ctx context.Context, entry *domain.IngestionEntry) error {
	return m.Called(ctx, entry).Error(0)
}

func (m *MockRepo) SaveBatch(ctx context.Context, entries []*domain.IngestionEntry) error {
	return m.Called(ctx, entries).Error(0)
}

func (m *MockRepo) FetchPending(ctx context.Context, limit, maxRetry int) ([]domain.IngestionEntry, error) {
	args := m.Called(ctx, limit, maxRetry)
	return args.Get(0).([]domain.IngestionEntry), args.Error(1)
}

func (m *MockRepo) IncrementRetry(ctx context.Context, id string) error {
	return m.Called(ctx, id).Error(0)
}

func (m *MockRepo) MoveToDLQ(ctx context.Context, entry *domain.IngestionEntry, reason string) error {
	return m.Called(ctx, entry, reason).Error(0)
}

func (m *MockRepo) UpdateStatus(ctx context.Context, id string, status domain.IngestionStatus, errLog string) error {
	return m.Called(ctx, id, status, errLog).Error(0)
}

// ─── IngestionService Tests ─────────────────────────────────────────────────

func newTestIngestSvc(repo domain.IngestionRepository, batchSize int, timeout time.Duration) *service.IngestionService {
	return service.NewIngestionService(repo, config.IngestConfig{
		BatchSize:    batchSize,
		BatchTimeout: timeout,
	})
}

func TestIngestionService_BufferAndFlushOnSize(t *testing.T) {
	repo := new(MockRepo)

	// SaveBatch sẽ được gọi 1 lần khi buffer đủ 3
	repo.On("SaveBatch", mock.Anything, mock.MatchedBy(func(entries []*domain.IngestionEntry) bool {
		return len(entries) == 3
	})).Return(nil)

	svc := newTestIngestSvc(repo, 3, 10*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go svc.Start(ctx)

	for i := 0; i < 3; i++ {
		_ = svc.ReceiveData(ctx, "proj", "src", "lead", []byte(`{}`))
	}

	// Chờ flush xảy ra
	time.Sleep(100 * time.Millisecond)
	repo.AssertExpectations(t)
}

func TestIngestionService_FlushOnTimeout(t *testing.T) {
	repo := new(MockRepo)

	// SaveBatch được gọi với 1 record dù chưa đủ batchSize=10
	repo.On("SaveBatch", mock.Anything, mock.Anything).Return(nil)

	svc := newTestIngestSvc(repo, 10, 100*time.Millisecond) // timeout 100ms
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go svc.Start(ctx)

	_ = svc.ReceiveData(ctx, "proj", "src", "lead", []byte(`{}`))

	// Chờ timeout kích hoạt flush
	time.Sleep(300 * time.Millisecond)
	repo.AssertExpectations(t)
}

func TestIngestionService_FlushFallbackOnSaveBatchError(t *testing.T) {
	repo := new(MockRepo)

	// Lần 1: SaveBatch thất bại → data trở lại buffer
	repo.On("SaveBatch", mock.Anything, mock.Anything).Return(errors.New("db down")).Once()
	// Lần 2+: SaveBatch thành công
	repo.On("SaveBatch", mock.Anything, mock.Anything).Return(nil)

	svc := newTestIngestSvc(repo, 1, 150*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go svc.Start(ctx)

	_ = svc.ReceiveData(ctx, "proj", "src", "lead", []byte(`{}`))

	// Chờ đủ thời gian: lần 1 fail (150ms), lần 2 success (300ms)
	time.Sleep(500 * time.Millisecond)

	// SaveBatch phải được gọi ít nhất 2 lần do data trả về buffer sau fallback
	repo.AssertNumberOfCalls(t, "SaveBatch", 2)
}

func TestIngestionService_Flush_EmptyBuffer(t *testing.T) {
	repo := new(MockRepo)
	// SaveBatch không được gọi khi buffer rỗng
	svc := newTestIngestSvc(repo, 10, 10*time.Second)
	svc.Flush(context.Background())
	repo.AssertNotCalled(t, "SaveBatch")
}

// ─── WorkerPool Tests ───────────────────────────────────────────────────────

type MockProcessor struct {
	resourceType string
	err          error
}

func (p *MockProcessor) ResourceType() string { return p.resourceType }
func (p *MockProcessor) Process(_ context.Context, _ []byte) error {
	return p.err
}

func newTestWorkerCfg() config.WorkerConfig {
	return config.WorkerConfig{
		NumWorkers:   2,
		JobBuffer:    10,
		PollInterval: 50 * time.Millisecond,
		MaxRetry:     3,
	}
}

func TestWorkerPool_ProcessSuccess(t *testing.T) {
	repo := new(MockRepo)
	entry := domain.IngestionEntry{ID: "1", ResourceType: "lead", RetryCount: 0}

	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{entry}, nil).Once()
	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{}, nil)
	repo.On("UpdateStatus", mock.Anything, "1", domain.StatusProcessing, "").Return(nil)
	repo.On("UpdateStatus", mock.Anything, "1", domain.StatusCompleted, "").Return(nil)

	wp := service.NewWorkerPool(repo, newTestWorkerCfg())
	wp.Register(&MockProcessor{resourceType: "lead", err: nil})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	go wp.Start(ctx)
	<-ctx.Done()

	repo.AssertCalled(t, "UpdateStatus", mock.Anything, "1", domain.StatusCompleted, "")
}

func TestWorkerPool_RetryOnProcessError(t *testing.T) {
	repo := new(MockRepo)
	entry := domain.IngestionEntry{ID: "2", ResourceType: "lead", RetryCount: 0}

	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{entry}, nil).Once()
	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{}, nil)
	repo.On("UpdateStatus", mock.Anything, "2", domain.StatusProcessing, "").Return(nil)
	repo.On("IncrementRetry", mock.Anything, "2").Return(nil)

	wp := service.NewWorkerPool(repo, newTestWorkerCfg())
	wp.Register(&MockProcessor{resourceType: "lead", err: errors.New("processing error")})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	go wp.Start(ctx)
	<-ctx.Done()

	repo.AssertCalled(t, "IncrementRetry", mock.Anything, "2")
}

func TestWorkerPool_FailAfterMaxRetry(t *testing.T) {
	repo := new(MockRepo)
	// RetryCount đã bằng MaxRetry-1 → lần này sẽ fail
	entry := domain.IngestionEntry{ID: "3", ResourceType: "lead", RetryCount: 2}

	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{entry}, nil).Once()
	repo.On("FetchPending", mock.Anything, 10, 3).Return([]domain.IngestionEntry{}, nil)
	repo.On("UpdateStatus", mock.Anything, "3", domain.StatusProcessing, "").Return(nil)
	repo.On("MoveToDLQ", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	wp := service.NewWorkerPool(repo, newTestWorkerCfg())
	wp.Register(&MockProcessor{resourceType: "lead", err: errors.New("fatal error")})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	go wp.Start(ctx)
	<-ctx.Done()

	repo.AssertCalled(t, "MoveToDLQ", mock.Anything, mock.Anything, mock.Anything)
}
