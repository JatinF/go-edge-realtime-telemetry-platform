// Package gateway validates, bounds, and durably commits events.
package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// ErrBusy means the bounded queue rejected the event.
var ErrBusy = errors.New("busy")

type job struct {
	protocol string
	ev       telemetry.Event
	result   chan error
}

// Gateway commits events on a fixed set of workers.
type Gateway struct {
	store   *storage.Store
	metrics *observe.Metrics
	jobs    chan job
	workers int
	wg      sync.WaitGroup
	// Pause, when set, blocks each worker before commit until it is closed.
	// Paused receives one signal per blocked worker. Both stay nil in production.
	Pause  <-chan struct{}
	Paused chan struct{}
}

// New starts workers. queueCapacity is the bound. It is never grown.
func New(ctx context.Context, store *storage.Store, metrics *observe.Metrics, workers, queueCapacity int) *Gateway {
	if workers < 1 {
		workers = 1
	}
	if queueCapacity < 1 {
		queueCapacity = 1
	}
	g := &Gateway{
		store:   store,
		metrics: metrics,
		jobs:    make(chan job, queueCapacity),
		workers: workers,
	}
	for i := 0; i < workers; i++ {
		g.wg.Add(1)
		go g.loop(ctx)
	}
	return g
}

// Wait blocks until the workers stop. Cancel the context passed to New first.
func (g *Gateway) Wait() { g.wg.Wait() }

// Depth is the current queue length.
func (g *Gateway) Depth() int { return len(g.jobs) }

// Capacity is the configured queue bound.
func (g *Gateway) Capacity() int { return cap(g.jobs) }

// Accept waits until the event is committed, is a duplicate of a commit, or is rejected.
// A nil error or storage.ErrDuplicate means the event is durable locally.
// That is not a cloud acknowledgment.
func (g *Gateway) Accept(ctx context.Context, protocol string, ev telemetry.Event) error {
	if err := ev.Validate(); err != nil {
		g.metrics.Dropped.WithLabelValues(protocol, "invalid").Inc()
		return err
	}
	if err := ctx.Err(); err != nil {
		g.metrics.Dropped.WithLabelValues(protocol, "cancelled").Inc()
		return err
	}
	start := time.Now()
	j := job{protocol: protocol, ev: ev, result: make(chan error, 1)}
	select {
	case g.jobs <- j:
		g.metrics.QueueDepth.Set(float64(len(g.jobs)))
	default:
		g.metrics.Dropped.WithLabelValues(protocol, "queue_full").Inc()
		return ErrBusy
	}
	err := g.wait(ctx, j)
	g.metrics.Ingest.WithLabelValues(protocol).Observe(time.Since(start).Seconds())
	g.metrics.QueueDepth.Set(float64(len(g.jobs)))
	return err
}

func (g *Gateway) wait(ctx context.Context, j job) error {
	select {
	case err := <-j.result:
		return err
	case <-ctx.Done():
	}
	select {
	case err := <-j.result:
		return err
	case <-time.After(2 * time.Second):
		return ctx.Err()
	}
}

func (g *Gateway) loop(ctx context.Context) {
	defer g.wg.Done()
	for {
		select {
		case <-ctx.Done():
			g.drain()
			return
		case j := <-g.jobs:
			if g.Pause != nil {
				if g.Paused != nil {
					select {
					case g.Paused <- struct{}{}:
					case <-ctx.Done():
						j.result <- ctx.Err()
						g.drain()
						return
					}
				}
				select {
				case <-g.Pause:
				case <-ctx.Done():
					j.result <- ctx.Err()
					g.drain()
					return
				}
			}
			j.result <- g.commit(ctx, j)
		}
	}
}

func (g *Gateway) drain() {
	for {
		select {
		case j := <-g.jobs:
			c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			j.result <- g.commit(c, j)
			cancel()
		default:
			return
		}
	}
}

func (g *Gateway) commit(ctx context.Context, j job) error {
	ctx, span := otel.Tracer("edge-gateway").Start(ctx, "persist")
	defer span.End()
	span.SetAttributes(attribute.String("protocol", j.protocol))
	err := g.store.Insert(ctx, j.ev, time.Now())
	switch {
	case err == nil:
		g.metrics.Persisted.WithLabelValues(j.protocol).Inc()
	case errors.Is(err, storage.ErrDuplicate):
		g.metrics.Duplicates.WithLabelValues(j.protocol).Inc()
	case errors.Is(err, storage.ErrDiskFull):
		g.metrics.Dropped.WithLabelValues(j.protocol, "disk_full").Inc()
	default:
		span.SetStatus(codes.Error, "persist failed")
	}
	if n, countErr := g.store.PendingCount(ctx); countErr == nil {
		g.metrics.Pending.Set(float64(n))
	}
	return err
}
