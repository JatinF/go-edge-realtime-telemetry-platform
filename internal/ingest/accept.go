// Package ingest is the boundary between a network receiver and the gateway.
package ingest

import (
	"context"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// Accepter commits one event locally or rejects it.
// A nil error means the event is durable on this gateway.
// It does not mean the cloud has the event.
type Accepter interface {
	Accept(ctx context.Context, protocol string, ev telemetry.Event) error
}
