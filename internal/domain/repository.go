package domain

import "context"

type IngestionRepository interface {
	Save(ctx context.Context, entry *IngestionEntry) error
	SaveBatch(ctx context.Context, entries []*IngestionEntry) error
	FetchPending(ctx context.Context, limit int, maxRetry int) ([]IngestionEntry, error)
	IncrementRetry(ctx context.Context, id string) error
	MoveToDLQ(ctx context.Context, entry *IngestionEntry, reason string) error
	SaveToDLQ(ctx context.Context, entry *IngestionEntry, reason string) error
	UpdateStatus(ctx context.Context, id string, status IngestionStatus, errLog string) error
}
