package pubsub

import (
	"log"
	"sync"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"github.com/celikmustaa/event-stream-service/internal/observability"
)

// Publisher defines the interface for a pub/sub system. This allows for
// decoupling the gRPC server from the concrete implementation, making it testable.
type Publisher interface {
	Subscribe(matchID string) (<-chan *pb.Event, func())
	Publish(event *pb.Event)
}

// PubSub manages topic-based subscriptions for real-time event streaming.
// It is a concrete implementation of the Publisher interface.
type PubSub struct {
	mu          sync.RWMutex
	subscribers map[string][]chan *pb.Event
}

func New() Publisher {
	return &PubSub{
		subscribers: make(map[string][]chan *pb.Event),
	}
}

// Subscribe creates a new subscription to a topic (matchID).
func (ps *PubSub) Subscribe(matchID string) (<-chan *pb.Event, func()) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	ch := make(chan *pb.Event, 100)

	ps.subscribers[matchID] = append(ps.subscribers[matchID], ch)

	unsubscribe := func() {
		ps.mu.Lock()
		defer ps.mu.Unlock()

		subs, ok := ps.subscribers[matchID]
		if !ok {
			return
		}

		for i, subCh := range subs {
			if subCh == ch {
				// Remove the item from the slice
				subs[i] = subs[len(subs)-1]
				ps.subscribers[matchID] = subs[:len(subs)-1]
				close(ch)
				break
			}
		}

		if len(ps.subscribers[matchID]) == 0 {
			delete(ps.subscribers, matchID)
		}
	}

	return ch, unsubscribe
}

// Publish sends an event to all active subscribers for that event's matchID.
func (ps *PubSub) Publish(event *pb.Event) {
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	matchID := event.GetMatchId()
	subscribers, ok := ps.subscribers[matchID]
	if !ok {
		return
	}

	for _, ch := range subscribers {
		select {
		case ch <- event:
		default:
			log.Printf("Dropping event for slow consumer on match %s", matchID)
			observability.EventsDroppedTotal.WithLabelValues(observability.DropReasonSlowConsumer).Inc()
		}
	}
}
