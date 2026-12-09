// Package protocol is the cloud batch contract.
package protocol

import "github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"

const (
	StatusAccepted  = "accepted"
	StatusDuplicate = "duplicate"
	StatusRejected  = "rejected"
)

// BatchRequest is POST /v1/events/batch.
type BatchRequest struct {
	Events []telemetry.Event `json:"events"`
}

// Result is one record inside the batch response.
type Result struct {
	DeviceID string `json:"device_id"`
	Sequence int64  `json:"sequence"`
	Status   string `json:"status"`
	Error    string `json:"error,omitempty"`
}

// BatchResponse lists each record. Accepted and duplicate are both durable successes.
type BatchResponse struct {
	Results []Result `json:"results"`
}

// Ack is the TCP application response. Persisted means the gateway committed the
// event locally. It does not mean the cloud has the event.
type Ack struct {
	Persisted bool   `json:"persisted"`
	Duplicate bool   `json:"duplicate,omitempty"`
	DeviceID  string `json:"device_id,omitempty"`
	Sequence  int64  `json:"sequence,omitempty"`
	Error     string `json:"error,omitempty"`
}
