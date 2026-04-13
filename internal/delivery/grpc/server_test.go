package grpc

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type subCounter struct {
	pubsub.Publisher
	wg sync.WaitGroup
}

func (sc *subCounter) Subscribe(matchID string) (<-chan *pb.Event, func()) {
	defer sc.wg.Done()
	return sc.Publisher.Subscribe(matchID)
}

type testEnv struct {
	client    pb.EventStreamClient
	psWrapper *subCounter
}

type testCase struct {
	name            string
	subscribeTo     []string
	publishEvent    *pb.Event
	shouldReceive   bool
	expectedMatchID string
}

func setupTestEnvironment(t *testing.T, tc testCase) *testEnv {
	t.Helper()

	const bufSize = 1024 * 1024
	lis := bufconn.Listen(bufSize)

	psWrapper := &subCounter{Publisher: pubsub.New()}
	if len(tc.subscribeTo) > 0 {
		psWrapper.wg.Add(len(tc.subscribeTo))
	}

	s := grpc.NewServer()
	pb.RegisterEventStreamServer(s, NewServer(psWrapper))
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	return &testEnv{
		client:    pb.NewEventStreamClient(conn),
		psWrapper: psWrapper,
	}
}

func TestSubscribe_TableDriven(t *testing.T) {
	testCases := []testCase{
		{
			name:            "should receive event for a single subscribed match",
			subscribeTo:     []string{"match-1"},
			publishEvent:    &pb.Event{MatchId: "match-1", Timestamp: 123},
			shouldReceive:   true,
			expectedMatchID: "match-1",
		},
		{
			name:          "should not receive event for a non-subscribed match",
			subscribeTo:   []string{"match-1"},
			publishEvent:  &pb.Event{MatchId: "match-2", Timestamp: 456},
			shouldReceive: false,
		},
		{
			name:            "should receive event when subscribed to multiple matches",
			subscribeTo:     []string{"match-1", "match-2"},
			publishEvent:    &pb.Event{MatchId: "match-2", Timestamp: 789},
			shouldReceive:   true,
			expectedMatchID: "match-2",
		},
		{
			name:          "should not receive event if nothing is published",
			subscribeTo:   []string{"match-1"},
			publishEvent:  nil,
			shouldReceive: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := setupTestEnvironment(t, tc)
			// Use a short timeout for the stream context to ensure non-receive
			// cases don't slow down the test suite.
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			stream, err := env.client.Subscribe(ctx, &pb.SubscriptionRequest{MatchIds: tc.subscribeTo})
			if err != nil {
				t.Fatalf("Subscribe failed: %v", err)
			}

			// Wait for the subscription to be ready before publishing.
			subscriptionIsReady := make(chan struct{})
			go func() {
				env.psWrapper.wg.Wait()
				close(subscriptionIsReady)
			}()

			select {
			case <-subscriptionIsReady:
				if tc.publishEvent != nil {
					env.psWrapper.Publish(tc.publishEvent)
				}
			case <-time.After(50 * time.Millisecond):
				// If we time out here, it's only a failure if we expected a subscription.
				if len(tc.subscribeTo) > 0 {
					t.Fatal("timed out waiting for server to register subscriptions")
				}
			}

			// --- Unified Assertion ---
			receivedEvent, err := stream.Recv()

			if tc.shouldReceive {
				if err != nil {
					t.Fatalf("Recv() failed when an event was expected: %v", err)
				}
				if receivedEvent.GetMatchId() != tc.expectedMatchID {
					t.Errorf("received event for wrong match. got %s, want %s", receivedEvent.GetMatchId(), tc.expectedMatchID)
				}
			} else {
				if err == nil {
					t.Fatalf("Recv() succeeded with event %+v when it should have failed", receivedEvent)
				}
			}
		})
	}
}
