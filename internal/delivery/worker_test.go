package delivery

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/cloudapi"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestOutageThenRecovery(t *testing.T) {
	edge := openEdge(t)
	cloud := openCloud(t)
	var up atomic.Bool
	api := (&cloudapi.Server{Store: cloud, Metrics: prometheus.NewRegistry(), Ready: cloud.Ping}).Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !up.Load() {
			time.Sleep(30 * time.Millisecond)
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		api.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	metrics := observe.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := &Worker{
		Store: edge, Metrics: metrics, URL: srv.URL,
		Interval: 20 * time.Millisecond, Batch: 10,
		Base: 10 * time.Millisecond, Cap: 50 * time.Millisecond,
		Client: &http.Client{Timeout: time.Second},
	}
	go func() { _ = worker.Run(ctx) }()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	if err := edge.Insert(context.Background(), ev, time.Now()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		return testutil.ToFloat64(metrics.Retries) >= 1
	})
	if n, err := cloud.Count(context.Background()); err != nil || n != 0 {
		t.Fatalf("cloud rows during outage %d %v", n, err)
	}
	up.Store(true)
	waitUntil(t, func() bool {
		n, err := edge.CountByState(context.Background(), storage.StateDelivered)
		return err == nil && n == 1
	})
	if n, err := cloud.Count(context.Background()); err != nil || n != 1 {
		t.Fatalf("cloud rows after recovery %d %v", n, err)
	}
	if histCount(t, metrics.Gatherer, "edge_delivery_latency_seconds") < 1 {
		t.Fatal("delivery latency was not recorded")
	}
}

func histCount(t *testing.T, g prometheus.Gatherer, name string) uint64 {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var n uint64
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if h := m.GetHistogram(); h != nil {
				n += h.GetSampleCount()
			}
		}
	}
	return n
}

func openEdge(t *testing.T) *storage.Store {
	t.Helper()
	store, err := storage.Open(filepath.Join(storetest.Dir(t), "edge.db"), 100)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func openCloud(t *testing.T) *cloudapi.Store {
	t.Helper()
	store, err := cloudapi.Open(filepath.Join(storetest.Dir(t), "cloud.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
