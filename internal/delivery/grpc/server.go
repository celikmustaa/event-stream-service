package grpc

import (
	"log"
	"sync"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"go.opentelemetry.io/otel/attribute"
)

// Server implements the gRPC EventStream service.
type Server struct {
	pb.UnimplementedEventStreamServer
	pubsub pubsub.Publisher // Depend on the interface, not the concrete type.
}

func NewServer(ps pubsub.Publisher) *Server {
	return &Server{
		pubsub: ps,
	}
}

// Subscribe is the gRPC streaming method that clients call.
func (s *Server) Subscribe(req *pb.SubscriptionRequest, stream pb.EventStream_SubscribeServer) error {
	matchIDs := req.GetMatchIds()
	log.Printf("New gRPC subscription for matches: %v", matchIDs)

	ctx := stream.Context()
	ctx, span := observability.Tracer().Start(ctx, "grpc.Subscribe")
	span.SetAttributes(attribute.Int("match_count", len(matchIDs)))
	defer span.End()

	eventsToStream := make(chan *pb.Event, 100)
	var wg sync.WaitGroup

	for _, id := range matchIDs {
		wg.Add(1)
		go func(matchID string) {
			defer wg.Done()
			subCh, unsubscribe := s.pubsub.Subscribe(matchID)
			defer unsubscribe()

			for {
				select {
				case <-ctx.Done():
					return
				case event, ok := <-subCh:
					if !ok {
						return
					}
					select {
					case eventsToStream <- event:
					case <-ctx.Done():
						return
					}
				}
			}
		}(id)
	}

	go func() {
		wg.Wait()
		close(eventsToStream)
	}()

	for event := range eventsToStream {
		if err := stream.Send(event); err != nil {
			log.Printf("gRPC stream send error: %v", err)
			return err
		}
		observability.EventsDeliveredGrpcTotal.Inc()
	}

	log.Printf("Subscription ended for matches: %v", matchIDs)
	return nil
}
