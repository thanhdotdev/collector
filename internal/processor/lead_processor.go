package processor

import (
	"context"
	"fmt"
	"log"
)

type LeadProcessor struct{}

func NewLeadProcessor() *LeadProcessor {
	return &LeadProcessor{}
}

func (p *LeadProcessor) ResourceType() string {
	return "lead"
}

func (p *LeadProcessor) Process(ctx context.Context, data []byte) error {
	log.Printf("[LeadProcessor] Processing lead data: %s", string(data))
	// Simulate processing logic
	if len(data) == 0 {
		return fmt.Errorf("empty data")
	}
	return nil
}
