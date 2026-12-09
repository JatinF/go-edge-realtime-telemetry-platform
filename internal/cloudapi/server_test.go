package cloudapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus"
)

func TestIdempotentBatchAndLatest(t *testing.T) {
	store := openCloud(t)
	srv := httptest.NewServer((&Server{Store: store, Metrics: prometheus.NewRegistry(), Ready: store.Ping}).Handler())
	t.Cleanup(srv.Close)
	ev := sim.Sample("SYN-PU-001", 4, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	older := sim.Sample("SYN-PU-001", 2, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	bad := ev
	bad.DeviceID = "SYN-PU-002"
	bad.Sequence = 1
	bad.Status = "NOPE"
	body := protocol.BatchRequest{Events: []telemetry.Event{ev, older, ev, bad}}
	resp := postBatch(t, srv.Client(), srv.URL, body)
	if resp.Results[0].Status != protocol.StatusAccepted || resp.Results[1].Status != protocol.StatusAccepted {
		t.Fatalf("first %+v", resp.Results)
	}
	if resp.Results[2].Status != protocol.StatusDuplicate {
		t.Fatalf("dup %+v", resp.Results[2])
	}
	if resp.Results[3].Status != protocol.StatusRejected {
		t.Fatalf("bad %+v", resp.Results[3])
	}
	res, err := srv.Client().Get(srv.URL + "/v1/devices/SYN-PU-001/latest")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var latest telemetry.Event
	if err := json.NewDecoder(res.Body).Decode(&latest); err != nil {
		t.Fatal(err)
	}
	if latest.Sequence != 4 {
		t.Fatalf("latest %d", latest.Sequence)
	}
	live, err := srv.Client().Get(srv.URL + "/health/live")
	if err != nil || live.StatusCode != 200 {
		t.Fatalf("live %v", err)
	}
	live.Body.Close()
	ready, err := srv.Client().Get(srv.URL + "/health/ready")
	if err != nil || ready.StatusCode != 200 {
		t.Fatalf("ready %v", err)
	}
	ready.Body.Close()
	metrics, err := srv.Client().Get(srv.URL + "/metrics")
	if err != nil || metrics.StatusCode != 200 {
		t.Fatalf("metrics %v", err)
	}
	metrics.Body.Close()
	if n, err := store.Count(context.Background()); err != nil || n != 2 {
		t.Fatalf("rows %d %v", n, err)
	}
}

func TestMTLSRejectsUntrustedClient(t *testing.T) {
	mat, err := security.WriteLabMaterial(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := security.ServerTLS(mat.ServerCert, mat.ServerKey, mat.CACert)
	if err != nil {
		t.Fatal(err)
	}
	store := openCloud(t)
	handler := (&Server{Store: store, Ready: store.Ping}).Handler()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	})
	goodCfg, err := security.ClientTLS(mat.ClientCert, mat.ClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	good := &http.Client{Transport: &http.Transport{TLSClientConfig: goodCfg}}
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	resp := postBatch(t, good, "https://"+ln.Addr().String(), protocol.BatchRequest{Events: []telemetry.Event{ev}})
	if resp.Results[0].Status != protocol.StatusAccepted {
		t.Fatalf("%+v", resp.Results[0])
	}
	badCfg, err := security.ClientTLS(mat.OtherClientCert, mat.OtherClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	bad := &http.Client{Transport: &http.Transport{TLSClientConfig: badCfg}}
	raw, _ := json.Marshal(protocol.BatchRequest{Events: []telemetry.Event{ev}})
	req, _ := http.NewRequest(http.MethodPost, "https://"+ln.Addr().String()+"/v1/events/batch", bytes.NewReader(raw))
	if _, err := bad.Do(req); err == nil {
		t.Fatal("untrusted client reached the cloud API")
	}
}

func postBatch(t *testing.T, client *http.Client, base string, body protocol.BatchRequest) protocol.BatchResponse {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Post(base+"/v1/events/batch", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	payload, _ := io.ReadAll(res.Body)
	if res.StatusCode != 200 {
		t.Fatalf("status %d %s", res.StatusCode, payload)
	}
	var out protocol.BatchResponse
	if err := json.Unmarshal(payload, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func openCloud(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(storetest.Dir(t), "cloud.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestReadyDown(t *testing.T) {
	store := openCloud(t)
	srv := httptest.NewServer((&Server{Store: store, Ready: func(context.Context) error { return errors.New("down") }}).Handler())
	t.Cleanup(srv.Close)
	res, err := srv.Client().Get(srv.URL + "/health/ready")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 503 {
		t.Fatalf("status %d", res.StatusCode)
	}
}
