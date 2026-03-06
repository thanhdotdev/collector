// Package sdk cung cấp một SDK đơn giản để gửi dữ liệu vào hệ thống ingestion.
//
// Cấu hình qua biến môi trường:
//
//	INGEST_HOST       - URL của server (mặc định: http://localhost:8080)
//	INGEST_PROJECT_ID - ID của dự án, ví dụ: "butl", "bship"
//	INGEST_SOURCE     - Nguồn gửi dữ liệu, ví dụ: "service_a", "mobile", "partner_api"
//
// Ví dụ sử dụng:
//
//	err := sdk.Send(ctx, Lead{Name: "Nguyen Van A"})
package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"
)

var httpClient = &http.Client{
	Timeout: 10 * time.Second,
}

func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

type ingestionRequest struct {
	ProjectID    string `json:"project_id"`
	Source       string `json:"source"`
	ResourceType string `json:"resource_type"`
	Data         any    `json:"data"`
}

// Send gửi dữ liệu vào hệ thống ingestion.
// project_id và source được đọc tự động từ biến môi trường.
// resourceType phải được truyền rõ ràng, ví dụ: "lead", "customer", "order".
//
// Ví dụ:
//
//	// Với env: INGEST_PROJECT_ID=butl, INGEST_SOURCE=service_a
//	sdk.Send(ctx, "lead", Lead{Name: "..."})
func Send(ctx context.Context, resourceType string, data any) error {
	projectID := getEnv("INGEST_PROJECT_ID", "")
	source := getEnv("INGEST_SOURCE", "")

	if projectID == "" {
		return errors.New("INGEST_PROJECT_ID environment variable is not set")
	}
	if source == "" {
		return errors.New("INGEST_SOURCE environment variable is not set")
	}

	host := getEnv("INGEST_HOST", "http://localhost:8080")
	url := fmt.Sprintf("%s/api/v1/ingest", host)

	payload := ingestionRequest{
		ProjectID:    projectID,
		Source:       source,
		ResourceType: resourceType,
		Data:         data,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("server returned unexpected status: %s", resp.Status)
	}

	return nil
}
