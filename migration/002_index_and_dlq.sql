-- Migration: add partial index for pending records and DLQ table
-- Run with: psql -U <user> -d <database> -f this_file.sql

-- 1. Partial index — tối ưu FetchPending query, tránh full table scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_data_ingestion_pending
    ON data_ingestion(created_at)
    WHERE status = 'pending';

-- 2. Dead Letter Queue table — lưu record failed sau khi hết retry
CREATE TABLE IF NOT EXISTS data_ingestion_dlq (
    LIKE data_ingestion INCLUDING ALL,
    moved_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    failure_reason TEXT
);
