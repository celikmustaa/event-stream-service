package ingest

import (
	"context"
	"time"

	"github.com/celikmustaa/event-stream-service/internal/model"
	"github.com/celikmustaa/event-stream-service/internal/processor"
)

type Service interface {
	IngestBatch(ctx context.Context, batch []model.IngestedEvent) error
}

type service struct {
	proc processor.Processor
}

func NewService(proc processor.Processor) Service {
	return &service{
		proc: proc,
	}
}

func (s *service) IngestBatch(ctx context.Context, batch []model.IngestedEvent) error {
	arrivalTime := time.Now().UnixNano()
	for i := range batch {
		if batch[i].MatchID == "" {
			continue
		}
		batch[i].ServerArrivalTime = arrivalTime
		s.proc.Process(batch[i])
	}
	return nil
}
