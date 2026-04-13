package observability

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestInitTracerProvider(t *testing.T) {
	var buf bytes.Buffer
	tp, err := InitTracerProvider(&buf)
	if err != nil {
		t.Fatalf("InitTracerProvider() returned error: %v", err)
	}

	tracer := Tracer()
	_, span := tracer.Start(context.Background(), "test-span")
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tp.Shutdown(ctx); err != nil {
		t.Fatalf("TracerProvider.Shutdown() returned error: %v", err)
	}

	if buf.Len() == 0 {
		t.Error("expected trace output to be written to buffer, but it was empty")
	}
}
