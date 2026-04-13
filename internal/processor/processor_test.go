package processor

import (
	"context"
	"testing"
	"time"

	"github.com/celikmustaa/event-stream-service/internal/model"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"github.com/celikmustaa/event-stream-service/internal/storage"
)

func TestProcessor_EventHandlingAndSaving(t *testing.T) {
	now := time.Now()
	arrival := now.UnixNano()

	testCases := []struct {
		name                string
		events              []model.IngestedEvent
		lateness            time.Duration
		expectedBufferSizes map[string]int
		expectedSaveCount   int
	}{
		{
			name: "should process and save a simple batch",
			events: []model.IngestedEvent{
				{MatchID: "match-1", Timestamp: now.Add(-10 * time.Second).UnixNano(), ServerArrivalTime: arrival},
			},
			expectedBufferSizes: map[string]int{},
			expectedSaveCount:   1,
		},
		{
			name: "should drop late events and not save them",
			events: []model.IngestedEvent{
				{MatchID: "match-late", Timestamp: now.Add(-2 * time.Minute).UnixNano(), ServerArrivalTime: arrival},
				{MatchID: "match-recent-and-saved", Timestamp: now.Add(-10 * time.Second).UnixNano(), ServerArrivalTime: arrival},
			},
			lateness:            1 * time.Minute,
			expectedBufferSizes: map[string]int{},
			expectedSaveCount:   1,
		},
		{
			name: "should not save events that are not old enough to be flushed",
			events: []model.IngestedEvent{
				{MatchID: "match-1", Timestamp: now.Add(-1 * time.Second).UnixNano(), ServerArrivalTime: arrival},
			},
			expectedBufferSizes: map[string]int{
				"match-1": 1,
			},
			expectedSaveCount: 0,
		},
		{
			name:                "should not save anything if there are no events",
			events:              []model.IngestedEvent{},
			expectedBufferSizes: map[string]int{},
			expectedSaveCount:   0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockStore := storage.NewMock()
			proc := New(mockStore, pubsub.New()).(*processor)
			if tc.lateness > 0 {
				proc.latenessThreshold = tc.lateness
			}

			// Directly call handleEvent to synchronously test the logic
			// without relying on the background goroutine.
			for _, event := range tc.events {
				proc.handleEvent(event)
			}

			proc.flushAndSaveAllBuffers(context.Background())

			proc.mu.RLock()
			defer proc.mu.RUnlock()

			if len(proc.buffers) != len(tc.expectedBufferSizes) {
				t.Fatalf("expected %d buffers, but found %d", len(tc.expectedBufferSizes), len(proc.buffers))
			}

			for matchID, expectedSize := range tc.expectedBufferSizes {
				buffer, ok := proc.buffers[matchID]
				if !ok {
					t.Errorf("expected buffer for match %s, but it was not found", matchID)
					continue
				}
				if size := buffer.Size(); size != expectedSize {
					t.Errorf("expected buffer for match %s to have size %d, got %d", matchID, expectedSize, size)
				}
			}

			if count := mockStore.Count(); count != tc.expectedSaveCount {
				t.Errorf("expected %d events to be saved, but got %d", tc.expectedSaveCount, count)
			}
		})
	}
}

func TestProcessor_GracefulShutdown(t *testing.T) {
	mockStore := storage.NewMock()
	proc := New(mockStore, pubsub.New())
	ctx, cancel := context.WithCancel(context.Background())

	proc.Start(ctx)
	cancel()

	done := make(chan struct{})
	go func() {
		proc.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("processor did not shut down within the timeout")
	}
}

func TestProcessor_GracefulShutdown_FlushesInFlightEvents(t *testing.T) {
	now := time.Now()
	mockStore := storage.NewMock()
	proc := New(mockStore, pubsub.New())
	ctx, cancel := context.WithCancel(context.Background())

	proc.Start(ctx)

	// Send events that will sit in the channel. Use timestamps old enough to be flushed.
	arrival := now.UnixNano()
	events := []model.IngestedEvent{
		{MatchID: "match-1", Timestamp: now.Add(-10 * time.Second).UnixNano(), ServerArrivalTime: arrival},
		{MatchID: "match-1", Timestamp: now.Add(-9 * time.Second).UnixNano(), ServerArrivalTime: arrival},
		{MatchID: "match-2", Timestamp: now.Add(-8 * time.Second).UnixNano(), ServerArrivalTime: arrival},
	}
	for _, e := range events {
		proc.Process(e)
	}

	// Trigger shutdown; processor should drain channel and perform final flush.
	cancel()
	proc.Wait()

	if count := mockStore.Count(); count != len(events) {
		t.Errorf("expected %d events to be persisted after graceful shutdown, got %d", len(events), count)
	}
}
