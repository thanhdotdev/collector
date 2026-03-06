package main

import (
	"collector-core/internal/app"
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gitlab.com/bship1/bship-common-go.git/pkg/zserver"
)

func main() {
	zserver.Init()
	defer zserver.Shutdown()

	application := app.New()

	srv := &http.Server{
		Addr:    ":" + application.Config.Port,
		Handler: application.Router,
	}

	// Context dùng chung cho IngestionService và WorkerPool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start IngestionService batch flush loop
	go application.IngestSvc.Start(ctx)

	go func() {
		log.Printf("🚀 Server starting on port %s", application.Config.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("❌ Failed to start server: %v", err)
		}
	}()

	// Start Worker Pool
	go application.WorkerPool.Start(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("🛑 Shutting down server...")

	// Bước 1: Dừng nhận request mới (HTTP server)
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("❌ Server forced to shutdown: %v", err)
	}

	// Bước 2: Flush toàn bộ buffer RAM còn lại xuống DB (giống Kafka producer flush)
	log.Println("📦 Flushing ingestion buffer to DB...")
	application.IngestSvc.Flush(context.Background())
	log.Println("✅ Ingestion buffer flushed")

	// Bước 3: Cancel context → WorkerPool dừng nhận job mới, xử lý hết queue hiện tại
	cancel()

	log.Println("✅ Server exited")
}
