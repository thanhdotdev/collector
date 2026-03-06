# collector-core

Hệ thống thu thập và xử lý dữ liệu từ nhiều nguồn khác nhau (mobile app, backend services, partner APIs). Được thiết kế theo mô hình **Database-backed Queue** với in-memory buffer để tối ưu write throughput và đảm bảo độ tin cậy cao.

---

## Kiến trúc tổng quan

```
Client / Service / Mobile App
        │
        │  POST /api/v1/ingest
        ▼
┌─────────────────────┐
│   HTTP Handler      │  ← Gin, validate request, trả 202 ngay
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  IngestionService   │  ← Buffer trong RAM (Thread-safe)
│  (In-Memory Buffer) │
│                     │  Fallback: Nếu DB lỗi lúc flush, 
│  Flush khi:         │  data quay lại buffer để chờ thử lại.
│  • đủ batchSize     │  ← INGEST_BATCH_SIZE
│  • hoặc timeout     │  ← INGEST_BATCH_TIMEOUT_SECONDS
└────────┬────────────┘
         │ Bulk INSERT
         ▼
┌─────────────────────┐
│    PostgreSQL        │  ← status: pending (có partial index)
│   data_ingestion    │
└────────┬────────────┘
         │ Poll mỗi N giây (FOR UPDATE SKIP LOCKED)
         ▼
┌─────────────────────┐
│    WorkerPool       │  ← N goroutines xử lý song song
│                     │
│  Worker 1 ──→ Process Success  → status: completed
│  Worker 2 ──→ Process Error    → status: pending, retry++
│  Worker N ──→ Max Retry reached → Move to DLQ Table
└─────────────────────┘
```

---

## Tính năng nổi bật

- **Zero Data Loss**: In-memory buffer có cơ chế fallback quay lại hàng chờ nếu DB gặp sự cố lúc flush.
- **Retry Logic**: Tự động thử lại các bản ghi lỗi với số lần cấu hình được.
- **Dead Letter Queue (DLQ)**: Cô lập các bản ghi lỗi vĩnh viễn sang bảng riêng để tránh block hàng chờ chính.
- **High Throughput**: Sử dụng GORM `CreateInBatches` và PostgreSQL `SKIP LOCKED` để scale nhiều instance.
- **Observability**: Tích hợp sẵn Prometheus metrics để theo dõi sức khỏe hệ thống theo thời gian thực.

---

## Flow hoạt động

### Nhận dữ liệu
1. Client gửi `POST /api/v1/ingest` với payload JSON.
2. Handler trả về `202 Accepted` ngay lập tức.
3. Data được tích lũy trong **in-memory buffer**.
4. Khi đủ điều kiện (Size/Timeout), hệ thống thực hiện **Bulk INSERT** xuống DB.

### Xử lý dữ liệu
1. `WorkerPool` poll DB mỗi `pollInterval` giây.
2. Dùng `FOR UPDATE SKIP LOCKED` để đảm bảo không xử lý trùng giữa các server instance.
3. Nếu xử lý lỗi: Tăng `retry_count` và thử lại sau.
4. Nếu hết lượt retry: Di chuyển bản ghi sang bảng `data_ingestion_dlq`.

---

## Cấu hình

### Database
| Biến | Mô tả | Default |
|---|---|---|
| `DB_HOST` | PostgreSQL host | `127.0.0.1` |
| `DB_PORT` | PostgreSQL port | `5432` |
| `DB_DATABASE` | Tên database | _(bắt buộc)_ |
| `DB_USERNAME` | Username | _(bắt buộc)_ |
| `DB_PASSWORD` | Password | _(bắt buộc)_ |

### Ingestion Buffer (RAM → DB)
| Biến | Mô tả | Default |
|---|---|---|
| `INGEST_BATCH_SIZE` | Flush khi đủ N records | `100` |
| `INGEST_BATCH_TIMEOUT_SECONDS` | Flush sau N giây dù chưa đủ | `30` |

### Worker Pool (DB → Processor)
| Biến | Mô tả | Default |
|---|---|---|
| `WORKER_NUM_WORKERS` | Số goroutine xử lý song song | `10` |
| `WORKER_JOB_BUFFER` | Kích thước job channel buffer | `100` |
| `WORKER_POLL_INTERVAL_SECONDS` | Tần suất poll DB (giây) | `5` |
| `WORKER_MAX_RETRY` | Số lần thử lại tối đa cho mỗi record | `3` |

---

## Giám sát (Monitoring)

Truy cập endpoint `/metrics` để thu thập dữ liệu cho Prometheus:
- `ingest_buffer_size`: Số record đang chờ trong RAM.
- `ingest_flush_total`: Tổng số lượt ghi xuống DB thành công.
- `worker_processed_total`: Thống kê record theo trạng thái (completed/failed/retry).
- `worker_queue_depth`: Số job đang nằm trong hàng chờ xử lý của workers.

---

## Database Schema

```sql
-- Bảng chính
CREATE TABLE data_ingestion (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id    VARCHAR(50),
    source        VARCHAR(50),
    resource_type VARCHAR(50),
    raw_content   JSONB,
    status        VARCHAR(20),   -- 'pending', 'processing', 'completed', 'failed'
    retry_count   INT DEFAULT 0,
    error_log     TEXT,
    created_at    TIMESTAMPTZ DEFAULT now(),
    updated_at    TIMESTAMPTZ DEFAULT now()
);

-- Partial Index tối ưu poll
CREATE INDEX idx_data_ingestion_pending ON data_ingestion(created_at) WHERE status = 'pending';

-- Bảng Dead Letter Queue (DLQ)
CREATE TABLE data_ingestion_dlq (
    LIKE data_ingestion INCLUDING ALL,
    moved_at       TIMESTAMPTZ DEFAULT now(),
    failure_reason TEXT
);
```

---

## Chạy local & Testing

```bash
# Cài đặt dependency và chạy server
go mod tidy
go run cmd/server/main.go

# Chạy Unit Tests (đã verify Ingestion & Worker logic)
go test ./internal/service/... -v
```
