package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/celikmustaa/event-stream-service/api/proto"
	deliveryGrpc "github.com/celikmustaa/event-stream-service/internal/delivery/grpc"
	"github.com/celikmustaa/event-stream-service/internal/ingest"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"github.com/celikmustaa/event-stream-service/internal/processor"
	"github.com/celikmustaa/event-stream-service/internal/pubsub"
	"github.com/celikmustaa/event-stream-service/internal/storage"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func main() {
	fmt.Println("Event stream service starting...")

	// --- Observability: tracing (stdout) ---
	tp, err := observability.InitTracerProvider(os.Stderr)
	if err != nil {
		log.Fatalf("Failed to init tracer: %v", err)
	}
	defer func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			log.Printf("Tracer shutdown error: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// --- Component Initialization ---
	store := storage.NewMock()
	ps := pubsub.New()
	proc := processor.New(store, ps)
	ingestionService := ingest.NewService(proc)
	ingestionHandler := ingest.NewHandler(ingestionService)

	// --- Initialize our gRPC handler and the base gRPC server ---
	grpcHandler := deliveryGrpc.NewServer(ps)
	baseGrpcServer := grpc.NewServer()
	pb.RegisterEventStreamServer(baseGrpcServer, grpcHandler)

	// --- Start Background Services ---
	proc.Start(ctx)

	// --- Start HTTP Server ---
	http.Handle("/ingest", ingestionHandler)
	http.Handle("/metrics", promhttp.Handler())
	httpServer := &http.Server{Addr: ":8080"}
	go func() {
		log.Println("HTTP server starting, listening on :8080")
		if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server failed to start: %v", err)
		}
	}()

	// --- Start gRPC Server ---
	grpcListener, err := net.Listen("tcp", ":9090")
	if err != nil {
		log.Fatalf("Failed to listen for gRPC: %v", err)
	}
	go func() {
		log.Println("gRPC server starting, listening on :9090")
		if err := baseGrpcServer.Serve(grpcListener); err != nil {
			log.Printf("gRPC server failed: %v", err)
		}
	}()

	// --- Graceful Shutdown ---
	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, syscall.SIGINT, syscall.SIGTERM)
	<-stopCh

	log.Println("Shutting down server...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	baseGrpcServer.GracefulStop()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	cancel()
	proc.Wait()

	log.Println("Server gracefully stopped.")
}
