CREATE TABLE data_ingestion (
                                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                                project_id VARCHAR(50),      -- ID của dự án: 'project_123', 'project_abc'
                                source VARCHAR(50),          -- 'mobile', 'service_a', 'partner_api'
                                resource_type VARCHAR(50),   -- 'customer', 'order', 'activity'
                                raw_content JSONB,           -- Lưu toàn bộ JSON gửi lên
                                status VARCHAR(20),          -- 'pending', 'processing', 'completed', 'failed'
                                retry_count INT DEFAULT 0,
                                error_log TEXT,
                                created_at TIMESTAMP DEFAULT NOW(),
                                updated_at TIMESTAMP DEFAULT NOW()
);
-- Index để Worker tìm hàng nhanh hơn
CREATE INDEX idx_ingestion_status_pending ON data_ingestion(status) WHERE status = 'pending';
CREATE INDEX idx_project_status ON data_ingestion(project_id, status);