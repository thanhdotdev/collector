package domain

import (
	"time"
)

type IngestionStatus string

const (
	StatusPending    IngestionStatus = "pending"
	StatusProcessing IngestionStatus = "processing"
	StatusCompleted  IngestionStatus = "completed"
	StatusFailed     IngestionStatus = "failed"
)

type IngestionEntry struct {
	ID           string          `gorm:"type:uuid;primaryKey;default:gen_random_uuid()" json:"id"`
	ProjectID    string          `gorm:"type:varchar(50)" json:"project_id"`    // "project_123", "project_abc"
	Source       string          `gorm:"type:varchar(50)" json:"source"`        // "mobile", "service_a", "partner_api"
	ResourceType string          `gorm:"type:varchar(50)" json:"resource_type"` // "customer", "order", "activity"
	RawContent   []byte          `gorm:"type:jsonb" json:"raw_content"`
	Status       IngestionStatus `gorm:"type:varchar(20)" json:"status"`
	RetryCount   int             `gorm:"default:0" json:"retry_count"`
	ErrorLog     string          `gorm:"type:text" json:"error_log"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

// TableName maps to the actual DB table name instead of GORM's default 'ingestion_entries'
func (IngestionEntry) TableName() string {
	return "data_ingestion"
}
