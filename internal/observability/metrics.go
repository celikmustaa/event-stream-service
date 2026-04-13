package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// EventsIngestedTotal is the total number of events accepted at the ingest endpoint.
	EventsIngestedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "eventstream_events_ingested_total",
		Help: "Total number of events accepted at the HTTP ingest endpoint.",
	})

	// EventsDroppedTotal counts events dropped by reason (channel_full, late, slow_consumer).
	EventsDroppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "eventstream_events_dropped_total",
			Help: "Total number of events dropped, by reason.",
		},
		[]string{"reason"},
	)

	// EventsPersistedTotal is the total number of events successfully saved to object storage.
	EventsPersistedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "eventstream_events_persisted_total",
		Help: "Total number of events persisted to object storage.",
	})

	// EventsDeliveredGrpcTotal is the total number of events sent to gRPC subscribers.
	EventsDeliveredGrpcTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "eventstream_events_delivered_grpc_total",
		Help: "Total number of events delivered to gRPC stream clients.",
	})

	// ProcessorBufferDepth is the current total number of events buffered across all matches.
	ProcessorBufferDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "eventstream_processor_buffer_depth",
		Help: "Current number of events in the processor reorder buffers (all matches).",
	})

	// IngestBatchSize observes the size of each ingested batch.
	IngestBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "eventstream_ingest_batch_size",
		Help:    "Size of event batches received at the ingest endpoint.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12), // 1 to 2048
	})
)

const (
	DropReasonChannelFull  = "channel_full"
	DropReasonLate         = "late"
	DropReasonSlowConsumer = "slow_consumer"
)
