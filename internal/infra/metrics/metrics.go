package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Ingestion Metrics
	IngestBufferSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ingest_buffer_size",
		Help: "Current number of records in the in-memory buffer",
	})
	IngestFlushTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ingest_flush_total",
		Help: "Total number of buffer flushes to DB",
	})
	IngestFlushDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "ingest_flush_duration_seconds",
		Help:    "Duration of buffer flush to DB",
		Buckets: prometheus.DefBuckets,
	})

	// Worker Metrics
	WorkerProcessedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_processed_total",
		Help: "Total number of records processed by workers",
	}, []string{"status", "resource_type"})

	WorkerQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "worker_queue_depth",
		Help: "Number of records in the job channel buffer",
	})
)
