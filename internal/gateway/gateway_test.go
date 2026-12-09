package gateway

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestAcceptPersistsAndDuplicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t)
	metrics := observe.New()
	gw := New(ctx, store, metrics, 2, 8)
	defer func() {
		cancel()
		gw.Wait()
	}()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	if err := gw.Accept(ctx, "tcp", ev); err != nil {
		t.Fatal(err)
	}
	if err := gw.Accept(ctx, "tcp", ev); err != storage.ErrDuplicate {
		t.Fatalf("duplicate %v", err)
	}
	if got := testutil.ToFloat64(metrics.Persisted.WithLabelValues("tcp")); got != 1 {
		t.Fatalf("persisted %v", got)
	}
	if got := testutil.ToFloat64(metrics.Duplicates.WithLabelValues("tcp")); got != 1 {
		t.Fatalf("duplicates %v", got)
	}
	bad := ev
	bad.Status = "DOWN"
	if err := gw.Accept(ctx, "tcp", bad); err == nil {
		t.Fatal("invalid event accepted")
	}
}

func TestQueueStaysBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t)
	metrics := observe.New()
	gw := New(ctx, store, metrics, 1, 1)
	pause := make(chan struct{})
	gw.Pause = pause
	gw.Paused = make(chan struct{}, 8)
	defer func() {
		cancel()
		gw.Wait()
	}()
	first := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	go func() { _ = gw.Accept(ctx, "tcp", first) }()
	select {
	case <-gw.Paused:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not pause")
	}
	second := sim.Sample("SYN-PU-001", 2, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	secondDone := make(chan error, 1)
	go func() { secondDone <- gw.Accept(ctx, "tcp", second) }()
	deadline := time.Now().Add(2 * time.Second)
	for gw.Depth() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	third := sim.Sample("SYN-PU-001", 3, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	if err := gw.Accept(ctx, "tcp", third); err != ErrBusy {
		t.Fatalf("busy %v", err)
	}
	if gw.Capacity() != 1 {
		t.Fatal("queue grew")
	}
	close(pause)
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued accept did not finish")
	}
	if got := testutil.ToFloat64(metrics.Dropped.WithLabelValues("tcp", "queue_full")); got < 1 {
		t.Fatalf("drops %v", got)
	}
}

func TestConcurrentAccept(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t)
	metrics := observe.New()
	gw := New(ctx, store, metrics, 4, 256)
	defer func() {
		cancel()
		gw.Wait()
	}()
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for d := 0; d < 8; d++ {
		wg.Add(1)
		go func(d int) {
			defer wg.Done()
			id := "SYN-PU-20" + string(rune('0'+d))
			for s := 1; s <= 25; s++ {
				ev := sim.Sample(id, int64(s), time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
				if err := gw.Accept(ctx, "tcp", ev); err != nil {
					errCh <- err
					return
				}
			}
		}(d)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func openStore(t *testing.T) *storage.Store {
	t.Helper()
	store, err := storage.Open(filepath.Join(storetest.Dir(t), "edge.db"), 100000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}
