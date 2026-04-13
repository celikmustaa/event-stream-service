package storage

import (
	"context"
	"log"
	"sync"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
)

// ObjectStore defines the contract for a persistence layer.
type ObjectStore interface {
	Save(ctx context.Context, event *pb.Event) error
}

// MockObjectStore is a simple, in-memory implementation of the ObjectStore.
type MockObjectStore struct {
	mu     sync.RWMutex
	events []*pb.Event
}

func NewMock() *MockObjectStore {
	return &MockObjectStore{
		events: make([]*pb.Event, 0),
	}
}

func (s *MockObjectStore) Save(ctx context.Context, event *pb.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.events = append(s.events, event)
	log.Printf("Mock-persisted event for match %s", event.GetMatchId())
	return nil
}

func (s *MockObjectStore) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.events)
}
