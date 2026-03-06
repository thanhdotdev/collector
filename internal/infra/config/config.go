package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Port     string
	Database DatabaseConfig
	Worker   WorkerConfig
	Ingest   IngestConfig
}

type DatabaseConfig struct {
	Connection string
	Host       string
	Port       string
	Database   string
	Username   string
	Password   string
}

type WorkerConfig struct {
	NumWorkers   int           // WORKER_NUM_WORKERS, default: 10
	JobBuffer    int           // WORKER_JOB_BUFFER, default: 100
	PollInterval time.Duration // WORKER_POLL_INTERVAL_SECONDS
	MaxRetry     int           // WORKER_MAX_RETRY: số lần retry tối đa trước khi chuyển DLQ, default: 3
}

type IngestConfig struct {
	BatchSize    int           // INGEST_BATCH_SIZE: flush khi đủ N records, default: 100
	BatchTimeout time.Duration // INGEST_BATCH_TIMEOUT_SECONDS: flush sau N giây, default: 30s
}

func Load() *Config {
	cfg := &Config{
		Port: GetConfig("PORT", "8080"),
		Database: DatabaseConfig{
			Connection: GetConfig("DB_CONNECTION", "postgres"),
			Host:       GetConfig("DB_HOST", "127.0.0.1"),
			Port:       GetConfig("DB_PORT", "5432"),
			Database:   GetConfig("DB_DATABASE", ""),
			Username:   GetConfig("DB_USERNAME", ""),
			Password:   GetConfig("DB_PASSWORD", ""),
		},
		Worker: WorkerConfig{
			NumWorkers:   GetConfig("WORKER_NUM_WORKERS", 10),
			JobBuffer:    GetConfig("WORKER_JOB_BUFFER", 100),
			PollInterval: time.Duration(GetConfig("WORKER_POLL_INTERVAL_SECONDS", 5)) * time.Second,
			MaxRetry:     GetConfig("WORKER_MAX_RETRY", 3),
		},
		Ingest: IngestConfig{
			BatchSize:    GetConfig("INGEST_BATCH_SIZE", 100),
			BatchTimeout: time.Duration(GetConfig("INGEST_BATCH_TIMEOUT_SECONDS", 30)) * time.Second,
		},
	}

	return cfg
}

func GetConfig[T any](key string, defaultValue T) T {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}

	switch any(defaultValue).(type) {
	case string:
		return any(value).(T)
	case int:
		if v, err := strconv.Atoi(value); err == nil {
			return any(v).(T)
		}
	case int64:
		if v, err := strconv.ParseInt(value, 10, 64); err == nil {
			return any(v).(T)
		}
	case int32:
		if v, err := strconv.ParseInt(value, 10, 32); err == nil {
			return any(int32(v)).(T)
		}
	case float64:
		if v, err := strconv.ParseFloat(value, 64); err == nil {
			return any(v).(T)
		}
	case bool:
		if v, err := strconv.ParseBool(value); err == nil {
			return any(v).(T)
		}
	}

	return defaultValue
}
