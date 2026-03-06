// Ví dụ sử dụng Go SDK để gửi dữ liệu ingestion.
//
// Cấu hình biến môi trường trước khi chạy:
//
//	export INGEST_HOST=https://ingest.butl.io
//	export INGEST_PROJECT_ID=butl
//	export INGEST_SOURCE=service_a
//	go run main.go
package main

import (
	"context"
	"fmt"
	"collector-core/pkg/collector"
	"log"
)

// Định nghĩa các struct data — 1 struct = 1 loại dữ liệu
type Lead struct {
	Name  string `json:"name"`
	Email string `json:"email"`
	Phone string `json:"phone"`
}

type Order struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	Currency   string  `json:"currency"`
}

type Activity struct {
	Action   string `json:"action"`
	Screen   string `json:"screen"`
	Duration int    `json:"duration_ms"`
}

func main() {
	ctx := context.Background()

	// 1. Gửi thông tin Lead mới
	err := collector.Send(ctx, "lead", Lead{
		Name:  "Nguyen Van A",
		Email: "a@example.com",
		Phone: "0901234567",
	})
	if err != nil {
		log.Fatalf("gửi lead thất bại: %v", err)
	}
	fmt.Println("✅ Lead đã được gửi")

	// 2. Gửi thông tin Order mới
	err = collector.Send(ctx, "order", Order{
		OrderID:    "ORD-001",
		CustomerID: "CUST-123",
		Amount:     599000,
		Currency:   "VND",
	})
	if err != nil {
		log.Fatalf("gửi order thất bại: %v", err)
	}
	fmt.Println("✅ Order đã được gửi")

	// 3. Gửi Activity của người dùng
	err = collector.Send(ctx, "activity", Activity{
		Action:   "button_click",
		Screen:   "checkout",
		Duration: 1500,
	})
	if err != nil {
		log.Fatalf("gửi activity thất bại: %v", err)
	}
	fmt.Println("✅ Activity đã được gửi")
}
