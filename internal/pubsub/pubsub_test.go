package pubsub

import (
	"testing"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestPublish_SlowSubscriberDropsEvents(t *testing.T) {
	ps := New()
	subCh, unsub := ps.Subscribe("match-slow")
	defer unsub()

	before := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonSlowConsumer))

	// Fill the subscriber channel (buffer size is 100)
	for i := 0; i < 100; i++ {
		ps.Publish(&pb.Event{MatchId: "match-slow", Timestamp: int64(i)})
	}

	// The next publish should drop because the channel is full
	ps.Publish(&pb.Event{MatchId: "match-slow", Timestamp: 999})

	after := testutil.ToFloat64(observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonSlowConsumer))
	if diff := after - before; diff != 1 {
		t.Errorf("expected slow_consumer drop counter to increment by 1, got %v", diff)
	}

	// Verify the subscriber channel still has its original events
	event := <-subCh
	if event.GetTimestamp() != 0 {
		t.Errorf("expected first event timestamp to be 0, got %d", event.GetTimestamp())
	}
}

func TestPublish_UnsubscribeStopsDelivery(t *testing.T) {
	ps := New()
	subCh, unsub := ps.Subscribe("match-1")

	ps.Publish(&pb.Event{MatchId: "match-1", Timestamp: 1})
	event := <-subCh
	if event.GetTimestamp() != 1 {
		t.Errorf("expected timestamp 1, got %d", event.GetTimestamp())
	}

	unsub()

	// After unsubscribe, channel should be closed
	_, ok := <-subCh
	if ok {
		t.Error("expected channel to be closed after unsubscribe")
	}
}
