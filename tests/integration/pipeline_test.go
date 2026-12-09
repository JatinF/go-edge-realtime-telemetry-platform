package integration

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/cloudapi"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/delivery"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/frame"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	tcpServer "github.com/JatinF/go-edge-realtime-telemetry-platform/internal/tcp"
	"github.com/prometheus/client_golang/prometheus"
)

func TestSimulatedEventSurvivesRestart(t *testing.T) {
	dir := storetest.Dir(t)
	cloudStore, err := cloudapi.Open(filepath.Join(dir, "cloud.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer cloudStore.Close()
	api := httptest.NewServer((&cloudapi.Server{Store: cloudStore, Metrics: prometheus.NewRegistry(), Ready: cloudStore.Ping}).Handler())
	defer api.Close()

	path := filepath.Join(dir, "edge.db")
	edge, err := storage.Open(path, 1000)
	if err != nil {
		t.Fatal(err)
	}
	metrics := observe.New()
	ctx, cancel := context.WithCancel(context.Background())
	gw := gateway.New(ctx, edge, metrics, 2, 32)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcp := &tcpServer.Server{Ingest: gw, Metrics: metrics}
	tcpDone := make(chan error, 1)
	go func() { tcpDone <- tcp.Serve(ctx, ln) }()
	workerCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		_ = (&delivery.Worker{
			Store: edge, Metrics: metrics, URL: api.URL,
			Interval: 15 * time.Millisecond, Batch: 10,
			Client: api.Client(),
		}).Run(workerCtx)
	}()

	ev := sim.Sample("SYN-PU-001", 11, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	ack := send(t, ln.Addr().String(), ev)
	if !ack.Persisted || ack.Duplicate {
		t.Fatalf("ack %+v", ack)
	}
	waitCount(t, cloudStore, 1)

	stopWorker()
	<-workerDone
	held := sim.Sample("SYN-PU-001", 12, time.Date(2026, 11, 18, 10, 0, 1, 0, time.UTC), nil)
	ack = send(t, ln.Addr().String(), held)
	if !ack.Persisted {
		t.Fatalf("held %+v", ack)
	}
	cancel()
	<-tcpDone
	gw.Wait()
	if err := edge.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.Open(path, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := reopened.CountByState(context.Background(), storage.StatePending); err != nil || n != 1 {
		_ = reopened.Close()
		t.Fatalf("pending after restart %d %v", n, err)
	}
	recovered, err := reopened.Recover(context.Background())
	if err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	if recovered != 0 && recovered != 1 {
		_ = reopened.Close()
		t.Fatalf("recover %d", recovered)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	secondDone := make(chan struct{})
	metrics2 := observe.New()
	go func() {
		defer close(secondDone)
		_ = (&delivery.Worker{
			Store: reopened, Metrics: metrics2, URL: api.URL,
			Interval: 15 * time.Millisecond, Batch: 10, Client: api.Client(),
		}).Run(ctx2)
	}()
	defer func() {
		cancel2()
		<-secondDone
		_ = reopened.Close()
	}()
	waitCount(t, cloudStore, 2)
	latest, ok, err := cloudStore.Latest(context.Background(), "SYN-PU-001")
	if err != nil || !ok || latest.Sequence != 12 {
		t.Fatalf("latest %+v %v %v", latest, ok, err)
	}
}

func send(t *testing.T, addr string, ev any) protocol.Ack {
	t.Helper()
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	framed, err := frame.Encode(raw)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write(framed); err != nil {
		t.Fatal(err)
	}
	body, err := frame.Read(conn, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	var ack protocol.Ack
	if err := json.Unmarshal(body, &ack); err != nil {
		t.Fatal(err)
	}
	return ack
}

func waitCount(t *testing.T, store *cloudapi.Store, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n, err := store.Count(context.Background())
		if err == nil && n == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	n, _ := store.Count(context.Background())
	t.Fatalf("cloud count %d want %d", n, want)
}
