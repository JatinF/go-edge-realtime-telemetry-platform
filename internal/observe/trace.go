package observe

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Ring keeps a bounded set of finished span names in process.
// It does not dial a collector. A span that falls out of the ring is discarded.
type Ring struct {
	cap   int
	mu    sync.Mutex
	names []string
}

// NewRing returns an exporter that retains at most cap span names.
func NewRing(cap int) *Ring {
	if cap < 1 {
		cap = 1
	}
	return &Ring{cap: cap}
}

// ExportSpans implements the OpenTelemetry span exporter.
func (r *Ring) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, sp := range spans {
		r.names = append(r.names, sp.Name())
		if len(r.names) > r.cap {
			r.names = r.names[len(r.names)-r.cap:]
		}
	}
	return nil
}

// Shutdown implements the OpenTelemetry span exporter.
func (r *Ring) Shutdown(context.Context) error { return nil }

// Names returns a copy of the retained span names.
func (r *Ring) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.names))
	copy(out, r.names)
	return out
}

// InstallTracer installs a process-local OpenTelemetry tracer provider.
// The returned function flushes and shuts the provider down.
// No network exporter is configured.
func InstallTracer(cap int) (func(context.Context) error, *Ring) {
	ring := NewRing(cap)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ring))
	otel.SetTracerProvider(provider)
	return provider.Shutdown, ring
}
