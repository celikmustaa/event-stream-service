package processor

import (
	"context"
	"testing"
	"time"

	"github.com/celikmustaa/event-stream-service/internal/buffer"
	"github.com/celikmustaa/event-stream-service/internal/model"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"github.com/celikmustaa/event-stream-service/internal/storage"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetrics_DroppedLateEvent(t *testing.T) {
	now := time.Now()
	arrival := now.UnixNano()
	mockStore := storage.NewMock()
	proc := New(mockStore, pubsub.New()).(*processor)
	proc.latenessThreshold = 1 * time.Minute

	before := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonLate))

	proc.handleEvent(model.IngestedEvent{
		MatchID:           "match-late",
		Timestamp:         now.Add(-2 * time.Minute).UnixNano(),
		ServerArrivalTime: arrival,
	})

	after := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonLate))
	if diff := after - before; diff != 1 {
		t.Errorf("expected dropped_late counter to increment by 1, got %v", diff)
	}
}

func TestMetrics_PersistedEvents(t *testing.T) {
	now := time.Now()
	arrival := now.UnixNano()
	mockStore := storage.NewMock()
	proc := New(mockStore, pubsub.New()).(*processor)

	before := testutil.ToFloat64(observability.EventsPersistedTotal)

	proc.handleEvent(model.IngestedEvent{
		MatchID:           "match-1",
		Timestamp:         now.Add(-10 * time.Second).UnixNano(),
		ServerArrivalTime: arrival,
	})
	proc.flushAndSaveAllBuffers(context.Background())

	after := testutil.ToFloat64(observability.EventsPersistedTotal)
	if diff := after - before; diff != 1 {
		t.Errorf("expected persisted counter to increment by 1, got %v", diff)
	}
}

func TestMetrics_BufferDepth(t *testing.T) {
	now := time.Now()
	arrival := now.UnixNano()
	mockStore := storage.NewMock()
	proc := New(mockStore, pubsub.New()).(*processor)

	proc.handleEvent(model.IngestedEvent{
		MatchID:           "match-1",
		Timestamp:         now.Add(-1 * time.Second).UnixNano(),
		ServerArrivalTime: arrival,
	})
	proc.handleEvent(model.IngestedEvent{
		MatchID:           "match-2",
		Timestamp:         now.Add(-1 * time.Second).UnixNano(),
		ServerArrivalTime: arrival,
	})

	depth := testutil.ToFloat64(observability.ProcessorBufferDepth)
	if depth < 2 {
		t.Errorf("expected buffer depth >= 2, got %v", depth)
	}
}

func TestMetrics_DroppedChannelFull(t *testing.T) {
	mockStore := storage.NewMock()
	p := &processor{
		eventCh:           make(chan model.IngestedEvent, 1), // tiny channel
		buffers:           make(map[string]*buffer.ReorderBuffer[model.IngestedEvent]),
		store:             mockStore,
		pubsub:            pubsub.New(),
		latenessThreshold: defaultLatenessThreshold,
	}

	before := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonChannelFull))

	// Fill the channel
	p.Process(model.IngestedEvent{MatchID: "m1"})
	// This one should be dropped
	p.Process(model.IngestedEvent{MatchID: "m2"})

	after := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonChannelFull))
	if diff := after - before; diff != 1 {
		t.Errorf("expected dropped_channel_full counter to increment by 1, got %v", diff)
	}
}
