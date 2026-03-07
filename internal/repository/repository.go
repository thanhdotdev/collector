package repository

import (
	"collector-core/internal/domain"
	"context"

	"gorm.io/gorm"
)

type pgRepo struct {
	db *gorm.DB
}

func NewIngestionRepository(db *gorm.DB) domain.IngestionRepository {
	return &pgRepo{db: db}
}

func (r *pgRepo) Save(ctx context.Context, entry *domain.IngestionEntry) error {
	return r.db.WithContext(ctx).Create(entry).Error
}

// SaveBatch dùng bulk INSERT để tối ưu write performance
func (r *pgRepo) SaveBatch(ctx context.Context, entries []*domain.IngestionEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).CreateInBatches(entries, 500).Error
}

// FetchPending lấy các record chờ xử lý, bỏ qua những record đã vượt maxRetry.
// FOR UPDATE SKIP LOCKED đảm bảo nhiều instance không xử lý trùng record.
func (r *pgRepo) FetchPending(ctx context.Context, limit int, maxRetry int) ([]domain.IngestionEntry, error) {
	var entries []domain.IngestionEntry
	err := r.db.WithContext(ctx).
		Raw(`SELECT * FROM data_ingestion
		     WHERE status = ? AND retry_count < ?
		     LIMIT ? FOR UPDATE SKIP LOCKED`,
			domain.StatusPending, maxRetry, limit).
		Scan(&entries).Error
	return entries, err
}

// IncrementRetry tăng retry_count và đặt lại status pending để worker thử lại.
func (r *pgRepo) IncrementRetry(ctx context.Context, id string) error {
	return r.db.WithContext(ctx).Model(&domain.IngestionEntry{}).
		Where("id = ?", id).
		Updates(map[string]interface{}{
			"status":      domain.StatusPending,
			"retry_count": gorm.Expr("retry_count + 1"),
		}).Error
}

func (r *pgRepo) MoveToDLQ(ctx context.Context, entry *domain.IngestionEntry, reason string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := r.saveToDLQ(tx, entry, reason); err != nil {
			return err
		}
		// 2. Xóa khỏi bảng chính
		return tx.Delete(entry).Error
	})
}

func (r *pgRepo) SaveToDLQ(ctx context.Context, entry *domain.IngestionEntry, reason string) error {
	return r.saveToDLQ(r.db.WithContext(ctx), entry, reason)
}

func (r *pgRepo) saveToDLQ(tx *gorm.DB, entry *domain.IngestionEntry, reason string) error {
	dlqData := map[string]interface{}{
		"id":             entry.ID,
		"project_id":     entry.ProjectID,
		"source":         entry.Source,
		"resource_type":  entry.ResourceType,
		"raw_content":    entry.RawContent,
		"status":         domain.StatusFailed,
		"retry_count":    entry.RetryCount,
		"error_log":      reason,
		"created_at":     entry.CreatedAt,
		"updated_at":     entry.UpdatedAt,
		"failure_reason": reason,
	}
	return tx.Table("data_ingestion_dlq").Create(dlqData).Error
}

func (r *pgRepo) UpdateStatus(ctx context.Context, id string, status domain.IngestionStatus, errLog string) error {
	return r.db.WithContext(ctx).Model(&domain.IngestionEntry{}).
		Where("id = ?", id).
		Updates(map[string]interface{}{
			"status":    status,
			"error_log": errLog,
		}).Error
}
