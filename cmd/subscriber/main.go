package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "localhost:9090", "gRPC server address")
	matches := flag.String("matches", "match-1", "comma-separated list of match IDs to subscribe to")
	flag.Parse()

	matchIDs := strings.Split(*matches, ",")
	fmt.Printf("Subscribing to matches: %v on %s\n", matchIDs, *addr)

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		stopCh := make(chan os.Signal, 1)
		signal.Notify(stopCh, syscall.SIGINT, syscall.SIGTERM)
		<-stopCh
		fmt.Println("\nShutting down subscriber...")
		cancel()
	}()

	stream, err := client.Subscribe(ctx, &pb.SubscriptionRequest{MatchIds: matchIDs})
	if err != nil {
		log.Fatalf("Subscribe failed: %v", err)
	}

	count := 0
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Fatalf("Recv error: %v", err)
		}
		count++
		fmt.Printf("[%d] match=%s ts=%d payload=%d bytes\n",
			count, event.GetMatchId(), event.GetTimestamp(), len(event.GetPayload()))
	}

	fmt.Printf("\nReceived %d events total.\n", count)
}
