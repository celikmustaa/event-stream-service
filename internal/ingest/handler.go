package ingest

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/celikmustaa/event-stream-service/internal/model"
	"github.com/celikmustaa/event-stream-service/internal/observability"
	"go.opentelemetry.io/otel/attribute"
)

type Handler struct {
	service Service
}

func NewHandler(service Service) *Handler {
	return &Handler{
		service: service,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	isGzipped := r.Header.Get("Content-Encoding") == "gzip"
	var reader io.ReadCloser
	var err error

	if isGzipped {
		reader, err = gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, "Invalid GZIP header", http.StatusBadRequest)
			return
		}
		defer reader.Close()
	} else {
		reader = r.Body
	}

	const maxBodySize = 1 * 1024 * 1024 // 1 MB
	limitedReader := &io.LimitedReader{R: reader, N: maxBodySize}

	var batch []model.IngestedEvent
	if err := json.NewDecoder(limitedReader).Decode(&batch); err != nil {
		if limitedReader.N <= 0 {
			http.Error(w, "Payload exceeds 1MB limit", http.StatusRequestEntityTooLarge)
			return
		}
		if isGzipped {
			http.Error(w, "Failed to decode GZIP-compressed JSON body", http.StatusBadRequest)
			return
		}
		http.Error(w, "Failed to decode JSON body", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	ctx, span := observability.Tracer().Start(ctx, "ingest.batch")
	span.SetAttributes(attribute.Int("batch_size", len(batch)))
	defer span.End()

	if err := h.service.IngestBatch(ctx, batch); err != nil {
		span.RecordError(err)
		http.Error(w, "Failed to process event batch", http.StatusInternalServerError)
		return
	}

	observability.EventsIngestedTotal.Add(float64(len(batch)))
	observability.IngestBatchSize.Observe(float64(len(batch)))

	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintf(w, "Accepted %d events", len(batch))
}
