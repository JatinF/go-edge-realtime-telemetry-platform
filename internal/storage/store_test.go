package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
)

func TestInsertDuplicateDiskAndRecover(t *testing.T) {
	ctx := context.Background()
	store := openTest(t, 1)
	if mode, err := store.JournalMode(ctx); err != nil || mode != "wal" {
		t.Fatalf("journal %s %v", mode, err)
	}
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	if err := store.Insert(ctx, ev, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(ctx, ev, time.Now()); err != ErrDuplicate {
		t.Fatalf("duplicate %v", err)
	}
	next := sim.Sample("SYN-PU-001", 2, time.Date(2026, 11, 18, 10, 0, 1, 0, time.UTC), nil)
	if err := store.Insert(ctx, next, time.Now()); err != ErrDiskFull {
		t.Fatalf("disk %v", err)
	}
	if err := store.MarkDelivered(ctx, ev.Key()); err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(ctx, next, time.Now()); err != nil {
		t.Fatal(err)
	}
	rows, err := store.Claim(ctx, time.Now().Add(time.Second), 10)
	if err != nil || len(rows) != 1 || rows[0].State != StateInFlight {
		t.Fatalf("claim %+v %v", rows, err)
	}
	if n, err := store.PendingCount(ctx); err != nil || n != 1 {
		t.Fatalf("pending %d %v", n, err)
	}
}

func TestReopenRecoversInFlight(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "edge.db")
	store, err := Open(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	ev := sim.Sample("SYN-PU-001", 7, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	if err := store.Insert(ctx, ev, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Claim(ctx, time.Now().Add(time.Second), 5); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	n, err := store.Recover(ctx)
	if err != nil || n != 1 {
		t.Fatalf("recover %d %v", n, err)
	}
	if got, err := store.CountByState(ctx, StatePending); err != nil || got != 1 {
		t.Fatalf("pending %d %v", got, err)
	}
}

func openTest(t *testing.T, max int) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "edge.db"), max)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}
