package app

import (
	"collector-core/internal/delivery/http"
	"collector-core/internal/infra/config"
	"collector-core/internal/infra/database"
	"collector-core/internal/processor"
	"collector-core/internal/repository"
	"collector-core/internal/service"
	nethttp "net/http"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"gorm.io/gorm"
)

type App struct {
	Config        *config.Config
	Router        *gin.Engine
	DB            *gorm.DB
	WorkerPool    *service.WorkerPool
	IngestSvc     *service.IngestionService
	IngestHandler *http.IngestHandler
}

func New() *App {
	cfg := config.Load()
	db := database.NewPostgres(cfg)

	repo := repository.NewIngestionRepository(db)
	ingestSvc := service.NewIngestionService(repo, cfg.Ingest)
	ingestHandler := http.NewIngestHandler(ingestSvc)
	workerPool := service.NewWorkerPool(repo, cfg.Worker)

	// Register Processors
	workerPool.Register(processor.NewLeadProcessor())

	app := &App{
		Config:        cfg,
		DB:            db,
		WorkerPool:    workerPool,
		IngestSvc:     ingestSvc,
		IngestHandler: ingestHandler,
	}

	app.Router = app.buildRouter()
	return app
}

func (a *App) buildRouter() *gin.Engine {
	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(nethttp.StatusOK, gin.H{"status": "ok"})
	})

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	http.RegisterRoutes(r, a.IngestHandler)

	return r
}
