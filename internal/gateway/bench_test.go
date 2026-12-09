package gateway

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
)

func BenchmarkPersist(b *testing.B) {
	store, err := storage.Open(filepath.Join(b.TempDir(), "edge.db"), 0)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
	gw := New(ctx, store, observe.New(), 4, 10000)
	defer func() {
		cancel()
		gw.Wait()
	}()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev.Sequence = int64(i + 1)
		if err := gw.Accept(ctx, "tcp", ev); err != nil {
			b.Fatal(err)
		}
	}
}
