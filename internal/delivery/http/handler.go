package http

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
)

// IngestionUsecase là interface định nghĩa tại nơi sử dụng (Go-idiomatic).
// Bất kỳ struct nào có method ReceiveData đều thỏa mãn interface này.
type IngestionUsecase interface {
	ReceiveData(ctx context.Context, projectID, source, resType string, data []byte) error
}

type IngestHandler struct {
	ingestSvc IngestionUsecase
}

func NewIngestHandler(ingestSvc IngestionUsecase) *IngestHandler {
	return &IngestHandler{
		ingestSvc: ingestSvc,
	}
}

func (h *IngestHandler) HandleIngest(c *gin.Context) {
	var req struct {
		ProjectID    string `json:"project_id" binding:"required"`
		Source       string `json:"source" binding:"required"`
		ResourceType string `json:"resource_type" binding:"required"`
		Data         any    `json:"data" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	dataBytes, _ := json.Marshal(req.Data)

	if err := h.ingestSvc.ReceiveData(c.Request.Context(), req.ProjectID, req.Source, req.ResourceType, dataBytes); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{"status": "accepted"})
}
