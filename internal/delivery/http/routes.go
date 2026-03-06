package http

import "github.com/gin-gonic/gin"

func RegisterRoutes(router *gin.Engine, handler *IngestHandler) {
	v1 := router.Group("/api/v1")
	{
		v1.POST("/ingest", handler.HandleIngest)
	}
}
