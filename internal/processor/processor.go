package processor

import (
	"context"
	"log"
	"sync"
	"time"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"github.com/celikmustaa/event-stream-service/internal/buffer"
	"github.com/celikmustaa/event-stream-service/internal/model"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"github.com/celikmustaa/event-stream-service/internal/storage"
	"go.opentelemetry.io/otel/attribute"
)

const (
	defaultLatenessThreshold = 1 * time.Minute
	defaultFlushInterval     = 2 * time.Second
	defaultFlushCutoff       = 5 * time.Second // Events older than this are considered ready to flush.
)

type Processor interface {
	Process(event model.IngestedEvent)
	Start(ctx context.Context)
	Wait()
}

type processor struct {
	eventCh           chan model.IngestedEvent
	buffers           map[string]*buffer.ReorderBuffer[model.IngestedEvent]
	store             storage.ObjectStore
	pubsub            pubsub.Publisher // Depend on the interface.
	mu                sync.RWMutex
	wg                sync.WaitGroup
	latenessThreshold time.Duration
}

func New(store storage.ObjectStore, pubsub pubsub.Publisher) Processor {
	return &processor{
		eventCh:           make(chan model.IngestedEvent, 1000),
		buffers:           make(map[string]*buffer.ReorderBuffer[model.IngestedEvent]),
		store:             store,
		pubsub:            pubsub,
		latenessThreshold: defaultLatenessThreshold,
	}
}

func (p *processor) Process(event model.IngestedEvent) {
	select {
	case p.eventCh <- event:
	default:
		log.Printf("Processor channel is full. Dropping event for match %s", event.MatchID)
		observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonChannelFull).Inc()
	}
}

func (p *processor) Start(ctx context.Context) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(defaultFlushInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				p.drainAndFlushOnShutdown(ctx)
				return
			case event := <-p.eventCh:
				p.handleEvent(event)
			case <-ticker.C:
				p.flushAndSaveAllBuffers(ctx)
			}
		}
	}()
}

// drainAndFlushOnShutdown drains remaining events from the channel, processes them,
// then performs a final flush of all buffers so in-flight events are persisted and published.
func (p *processor) drainAndFlushOnShutdown(ctx context.Context) {
	log.Printf("Processor shutting down. Draining %d events from channel.", len(p.eventCh))

	for len(p.eventCh) > 0 {
		event := <-p.eventCh
		p.handleEvent(event)
	}

	// Final flush: use a very high cutoff to flush all buffered events.
	p.flushAndSaveAllBuffersWithCutoff(ctx, time.Now().UnixNano())
	log.Printf("Processor shutdown complete. All in-flight events flushed.")
}

func (p *processor) Wait() {
	p.wg.Wait()
}

func (p *processor) handleEvent(event model.IngestedEvent) {
	latenessLimit := time.Now().Add(-p.latenessThreshold).UnixNano()
	if event.Timestamp < latenessLimit {
		log.Printf("Dropping late event for match %s (timestamp: %d)", event.MatchID, event.Timestamp)
		observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonLate).Inc()
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	b, ok := p.buffers[event.MatchID]
	if !ok {
		b = buffer.NewReorderBuffer[model.IngestedEvent]()
		p.buffers[event.MatchID] = b
	}
	b.Add(event)
	p.recordBufferDepth()
}

func (p *processor) flushAndSaveAllBuffers(ctx context.Context) {
	cutoff := time.Now().Add(-defaultFlushCutoff).UnixNano()
	p.flushAndSaveAllBuffersWithCutoff(ctx, cutoff)
}

func (p *processor) flushAndSaveAllBuffersWithCutoff(ctx context.Context, cutoff int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for matchID, b := range p.buffers {
		flushed := b.Flush(cutoff)
		if len(flushed) > 0 {
			p.saveAndPublishEvents(ctx, matchID, flushed)
		}

		if b.Size() == 0 {
			delete(p.buffers, matchID)
		}
	}
	p.recordBufferDepth()
}

func (p *processor) recordBufferDepth() {
	depth := 0
	for _, b := range p.buffers {
		depth += b.Size()
	}
	observability.ProcessorBufferDepth.Set(float64(depth))
}

func (p *processor) saveAndPublishEvents(ctx context.Context, matchID string, events []model.IngestedEvent) {
	ctx, span := observability.Tracer().Start(ctx, "processor.flush_and_deliver")
	span.SetAttributes(
		attribute.String("match_id", matchID),
		attribute.Int("event_count", len(events)),
	)
	defer span.End()

	log.Printf("Processing %d ordered events for match %s", len(events), matchID)
	for _, event := range events {
		pbEvent := &pb.Event{
			MatchId:           event.MatchID,
			Timestamp:         event.Timestamp,
			Payload:           event.Payload,
			ServerArrivalTime: event.ServerArrivalTime,
		}

		if err := p.store.Save(ctx, pbEvent); err != nil {
			log.Printf("Failed to save event for match %s: %v", matchID, err)
		} else {
			observability.EventsPersistedTotal.Inc()
		}

		p.pubsub.Publish(pbEvent)
	}
}
