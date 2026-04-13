package model

import "encoding/json"

type IngestedEvent struct {
	MatchID           string          `json:"match_id"`
	Timestamp         int64           `json:"timestamp"` // Unix nanoseconds for precision.
	Payload           json.RawMessage `json:"payload"`   // The rest of the arbitrary JSON event data.
	ServerArrivalTime int64           // Set at HTTP ingest; Unix nanoseconds when the server received the batch.
}

func (e IngestedEvent) GetTimestamp() int64 {
	return e.Timestamp
}
