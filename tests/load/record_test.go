package load

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/config"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/frame"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	tcpServer "github.com/JatinF/go-edge-realtime-telemetry-platform/internal/tcp"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// TestRecordLocalIngest writes benchmarks/latest.json only when EDGE_RECORD_BENCH=1.
// Ordinary test and CI runs skip it so they do not overwrite a measurement.
func TestRecordLocalIngest(t *testing.T) {
	if os.Getenv("EDGE_RECORD_BENCH") != "1" {
		t.Skip("EDGE_RECORD_BENCH is not 1; benchmarks/latest.json is left unchanged")
	}
	hw := map[string]string{
		"processor":          os.Getenv("EDGE_HW_CPU"),
		"cores":              os.Getenv("EDGE_HW_CORES"),
		"logical_processors": os.Getenv("EDGE_HW_LOGICAL"),
		"memory_total_kb":    os.Getenv("EDGE_HW_MEM_TOTAL_KB"),
		"memory_free_kb":     os.Getenv("EDGE_HW_MEM_FREE_KB"),
		"source":             "caller-supplied EDGE_HW_* from the same session as this process",
	}
	for _, key := range []string{"processor", "cores", "logical_processors", "memory_total_kb", "memory_free_kb"} {
		if hw[key] == "" {
			t.Fatalf("EDGE_HW_%s is empty; this test does not invent hardware", key)
		}
	}

	inProc := measureAccept(t, 1000, 100)
	tcpSample := measureTCP(t, 300, 100)
	report := map[string]any{
		"recorded":   true,
		"notice":     config.Notice,
		"when":       time.Now().UTC().Format(time.RFC3339),
		"go":         runtime.Version(),
		"goos":       runtime.GOOS,
		"goarch":     runtime.GOARCH,
		"gomaxprocs": runtime.GOMAXPROCS(0),
		"hardware":   hw,
		"samples": map[string]any{
			"in_process_accept": inProc,
			"tcp_loopback":      tcpSample,
		},
		"goals_are_targets_not_results": map[string]any{
			"sustained_ingest_events_per_second": map[string]int{"initial": 1000, "stretch": 10000},
			"devices":                            map[string]int{"initial": 100, "stretch": 1000},
			"local_ingest_p95_ms":                map[string]int{"initial": 50, "stretch": 20},
		},
		"race_detector": "not this process; go test -race is a separate command",
		"not_measured_by_this_test": []string{
			"docker", "kubernetes", "mosquitto", "grafana", "prometheus server", "tc netem",
		},
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	root := moduleRoot(t)
	dir := filepath.Join(root, "benchmarks")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "latest.json")
	if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s", path)
}

func measureAccept(t *testing.T, events, devices int) map[string]any {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "edge.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
	gw := gateway.New(ctx, store, observe.New(), 4, config.DefaultQueue)
	defer func() {
		cancel()
		gw.Wait()
	}()
	if gw.Capacity() != config.DefaultQueue {
		t.Fatalf("queue capacity %d", gw.Capacity())
	}
	payload := payloadSize(t)
	lat := make([]time.Duration, events)
	start := time.Now()
	for i := 0; i < events; i++ {
		ev := sim.Sample(deviceID(i, devices), int64(i+1), time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
		t0 := time.Now()
		if err := gw.Accept(ctx, "tcp", ev); err != nil {
			t.Fatal(err)
		}
		lat[i] = time.Since(t0)
	}
	elapsed := time.Since(start)
	if gw.Capacity() != config.DefaultQueue {
		t.Fatal("queue capacity changed")
	}
	return sampleReport("gateway.Accept into sqlite on one connection, no socket", events, devices, payload, elapsed, lat)
}

func measureTCP(t *testing.T, events, devices int) map[string]any {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "edge.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
	metrics := observe.New()
	gw := gateway.New(ctx, store, metrics, 4, config.DefaultQueue)
	defer func() {
		cancel()
		gw.Wait()
	}()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &tcpServer.Server{Ingest: gw, Metrics: metrics}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	payload := payloadSize(t)
	lat := make([]time.Duration, events)
	start := time.Now()
	for i := 0; i < events; i++ {
		ev := sim.Sample(deviceID(i, devices), int64(i+1), time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		framed, err := frame.Encode(raw)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		t0 := time.Now()
		if _, err := conn.Write(framed); err != nil {
			t.Fatal(err)
		}
		if _, err := frame.Read(conn, telemetry.MaxJSONBytes); err != nil {
			t.Fatal(err)
		}
		lat[i] = time.Since(t0)
	}
	elapsed := time.Since(start)
	_ = conn.Close()
	cancel()
	<-done
	return sampleReport("one TCP connection, 4-byte length prefix, 127.0.0.1, ack after local commit", events, devices, payload, elapsed, lat)
}

func sampleReport(transport string, events, devices, payload int, elapsed time.Duration, lat []time.Duration) map[string]any {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return map[string]any{
		"transport":         transport,
		"events":            events,
		"devices":           devices,
		"payload_bytes":     payload,
		"duration_seconds":  roundSeconds(elapsed),
		"events_per_second": perSecond(events, elapsed),
		"latency_ms": map[string]float64{
			"p50": ms(percentile(lat, 0.50)),
			"p95": ms(percentile(lat, 0.95)),
			"p99": ms(percentile(lat, 0.99)),
		},
	}
}

func payloadSize(t *testing.T) int {
	t.Helper()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return len(raw)
}

func deviceID(i, devices int) string {
	n := (i % devices) + 1
	return fmt.Sprintf("SYN-PU-%03d", n)
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func ms(d time.Duration) float64 {
	return math.Round(float64(d.Microseconds())/10) / 100
}

func roundSeconds(d time.Duration) float64 {
	return math.Round(float64(d)/float64(time.Millisecond)) / 1000
}

func perSecond(events int, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return math.Round(float64(events)/elapsed.Seconds()*1000) / 1000
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
