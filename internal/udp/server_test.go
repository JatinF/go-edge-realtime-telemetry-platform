package udp

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMalformedOversizeAndOutOfOrder(t *testing.T) {
	store := openStore(t)
	metrics := observe.New()
	gwCtx, gwCancel := context.WithCancel(context.Background())
	gw := gateway.New(gwCtx, store, metrics, 2, 16)
	conn := listenUDP(t)
	srv := &Server{Ingest: gw, Metrics: metrics, Workers: 2, Queue: 8}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(srvCtx, conn) }()
	defer func() {
		srvCancel()
		<-done
		gwCancel()
		gw.Wait()
	}()
	target := conn.LocalAddr().String()
	waitFor(t, func() bool {
		sendUDP(t, target, []byte("not-json"))
		return testutil.ToFloat64(metrics.Dropped.WithLabelValues("udp", "malformed")) >= 1
	})
	first := sim.Sample("SYN-PU-001", 5, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	second := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 1, 0, time.UTC), nil)
	raw5, _ := json.Marshal(first)
	raw1, _ := json.Marshal(second)
	tries := 0
	waitFor(t, func() bool {
		if tries < 5 {
			sendUDP(t, target, bytesOf(1300))
			sendUDP(t, target, raw5)
			sendUDP(t, target, raw1)
			tries++
		}
		n, err := store.CountByState(context.Background(), storage.StatePending)
		return err == nil && n == 2 &&
			testutil.ToFloat64(metrics.Dropped.WithLabelValues("udp", "malformed")) >= 1 &&
			testutil.ToFloat64(metrics.Dropped.WithLabelValues("udp", "oversize")) >= 1 &&
			testutil.ToFloat64(metrics.UDPOutOfOrder) >= 1
	})
}

func TestQueueFullDrops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	metrics := observe.New()
	release := make(chan struct{})
	gate := &blockAccept{release: release, started: make(chan struct{})}
	conn := listenUDP(t)
	srv := &Server{Ingest: gate, Metrics: metrics, Workers: 1, Queue: 1}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, conn) }()
	defer func() {
		close(release)
		cancel()
		<-done
	}()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	target := conn.LocalAddr().String()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		sendUDP(t, target, raw)
		select {
		case <-gate.started:
			deadline = time.Time{}
		default:
			time.Sleep(10 * time.Millisecond)
		}
		if deadline.IsZero() {
			break
		}
	}
	if deadline.IsZero() == false && len(gate.started) == 0 {
		select {
		case <-gate.started:
		default:
			t.Fatal("worker did not start")
		}
	}
	for i := 0; i < 30; i++ {
		sendUDP(t, target, raw)
	}
	waitFor(t, func() bool {
		return testutil.ToFloat64(metrics.Dropped.WithLabelValues("udp", "queue_full")) >= 1
	})
}

func TestHMACReplay(t *testing.T) {
	store := openStore(t)
	metrics := observe.New()
	gwCtx, gwCancel := context.WithCancel(context.Background())
	gw := gateway.New(gwCtx, store, metrics, 1, 8)
	auth := security.NewDatagramAuth([]byte("lab-secret"), time.Minute)
	conn := listenUDP(t)
	srv := &Server{Ingest: gw, Metrics: metrics, HMAC: auth, Workers: 1, Queue: 4}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(srvCtx, conn) }()
	defer func() {
		srvCancel()
		<-done
		gwCancel()
		gw.Wait()
	}()
	ev := sim.Sample("SYN-PU-001", 3, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	sealed, err := auth.Seal(ev, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	target := conn.LocalAddr().String()
	waitFor(t, func() bool {
		sendUDP(t, target, sealed)
		n, err := store.CountByState(context.Background(), storage.StatePending)
		return err == nil && n == 1
	})
	sendUDP(t, target, sealed)
	sendUDP(t, target, []byte(`{"schema_version":1}`))
	waitFor(t, func() bool {
		n, err := store.CountByState(context.Background(), storage.StatePending)
		return err == nil && n == 1 && testutil.ToFloat64(metrics.Dropped.WithLabelValues("udp", "auth")) >= 2
	})
}

type blockAccept struct {
	release chan struct{}
	started chan struct{}
	once    sync.Once
}

func (b *blockAccept) Accept(ctx context.Context, _ string, _ telemetry.Event) error {
	b.once.Do(func() { close(b.started) })
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func openStore(t *testing.T) *storage.Store {
	t.Helper()
	store, err := storage.Open(filepath.Join(storetest.Dir(t), "edge.db"), 100)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func sendUDP(t *testing.T, addr string, payload []byte) {
	t.Helper()
	conn, err := net.Dial("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(payload); err != nil {
		t.Fatal(err)
	}
}

func bytesOf(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = 'x'
	}
	return out
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
