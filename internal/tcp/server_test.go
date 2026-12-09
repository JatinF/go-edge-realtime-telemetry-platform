package tcp

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/frame"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestAckMeansLocalCommit(t *testing.T) {
	srv, addr, metrics, cleanup := startTCP(t, 100, 4)
	defer cleanup()
	ev := sim.Sample("SYN-PU-001", 4, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	ack := roundTrip(t, addr, raw)
	if !ack.Persisted || ack.Duplicate || ack.Error != "" {
		t.Fatalf("ack %+v", ack)
	}
	again := roundTrip(t, addr, raw)
	if !again.Persisted || !again.Duplicate {
		t.Fatalf("dup ack %+v", again)
	}
	bad := roundTrip(t, addr, []byte("{"))
	if bad.Error != "invalid" || bad.Persisted {
		t.Fatalf("invalid %+v", bad)
	}
	if got := testutil.ToFloat64(metrics.Persisted.WithLabelValues("tcp")); got != 1 {
		t.Fatalf("persisted %v", got)
	}
	_ = srv
}

func TestDiskFullAndConnectionLimit(t *testing.T) {
	_, addr, metrics, cleanup := startTCP(t, 1, 1)
	defer cleanup()
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	if ack := roundTrip(t, addr, raw); !ack.Persisted {
		t.Fatalf("first %+v", ack)
	}
	// MaxConns is 1. Wait until the first handler releases the slot.
	waitActive(t, metrics, 0)
	next := sim.Sample("SYN-PU-001", 2, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ = json.Marshal(next)
	if ack := roundTrip(t, addr, raw); ack.Error != "disk_full" {
		t.Fatalf("disk %+v", ack)
	}
	waitActive(t, metrics, 0)
	hold, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	waitActive(t, metrics, 1)
	extra, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	_ = extra.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 8)
	if _, err := extra.Read(buf); err == nil {
		t.Fatal("connection over the limit stayed open for a payload")
	}
	if got := testutil.ToFloat64(metrics.Dropped.WithLabelValues("tcp", "connection_limit")); got < 1 {
		t.Fatalf("limit drops %v", got)
	}
}

func TestOversizeCloses(t *testing.T) {
	_, addr, metrics, cleanup := startTCP(t, 10, 4)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var hdr [4]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = 0, 1, 0, 1
	if _, err := conn.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 8)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("oversize frame got a body")
	}
	deadline := time.Now().Add(2 * time.Second)
	for testutil.ToFloat64(metrics.Dropped.WithLabelValues("tcp", "oversize")) < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := testutil.ToFloat64(metrics.Dropped.WithLabelValues("tcp", "oversize")); got < 1 {
		t.Fatalf("oversize %v", got)
	}
}

func TestGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t, 10)
	metrics := observe.New()
	gw := gateway.New(ctx, store, metrics, 1, 4)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Ingest: gw, Metrics: metrics, ReadTimeout: 200 * time.Millisecond, MaxConns: 2}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not return")
	}
	gw.Wait()
}

func TestRejectsUntrustedClient(t *testing.T) {
	mat, err := security.WriteLabMaterial(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := security.ServerTLS(mat.ServerCert, mat.ServerKey, mat.CACert)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t, 10)
	metrics := observe.New()
	gw := gateway.New(ctx, store, metrics, 1, 4)
	defer func() {
		cancel()
		gw.Wait()
	}()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Ingest: gw, Metrics: metrics, TLS: func(c net.Conn) net.Conn { return tls.Server(c, serverCfg) }}
	go func() { _ = srv.Serve(ctx, ln) }()
	good, err := security.ClientTLS(mat.ClientCert, mat.ClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.Dial("tcp", ln.Addr().String(), good)
	if err != nil {
		t.Fatal(err)
	}
	ev := sim.Sample("SYN-PU-001", 9, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	framed, _ := frame.Encode(raw)
	if _, err := conn.Write(framed); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	body, err := frame.Read(conn, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	var ack protocol.Ack
	if err := json.Unmarshal(body, &ack); err != nil || !ack.Persisted {
		t.Fatalf("tls ack %+v %v", ack, err)
	}
	_ = conn.Close()
	bad, err := security.ClientTLS(mat.OtherClientCert, mat.OtherClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	// Present the untrusted certificate even when the server's CA list does not include its issuer.
	other, err := tls.LoadX509KeyPair(mat.OtherClientCert, mat.OtherClientKey)
	if err != nil {
		t.Fatal(err)
	}
	bad.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &other, nil
	}
	rawConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	badConn := tls.Client(rawConn, bad)
	_ = badConn.SetDeadline(time.Now().Add(2 * time.Second))
	if err := badConn.Handshake(); err != nil {
		return
	}
	payload, err := frame.Encode([]byte(`{"not":"valid"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = badConn.Write(payload)
	if _, err := frame.Read(badConn, 1024); err == nil {
		t.Fatal("untrusted client certificate was accepted")
	}
}

func startTCP(t *testing.T, maxRows, maxConns int) (*Server, string, *observe.Metrics, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	store := openStore(t, maxRows)
	metrics := observe.New()
	gw := gateway.New(ctx, store, metrics, 2, 8)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Ingest: gw, Metrics: metrics, MaxConns: maxConns, ReadTimeout: time.Second, WriteTimeout: time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	return srv, ln.Addr().String(), metrics, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Errorf("tcp serve did not stop")
		}
		gw.Wait()
	}
}

func openStore(t *testing.T, max int) *storage.Store {
	t.Helper()
	store, err := storage.Open(filepath.Join(storetest.Dir(t), "edge.db"), max)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func waitActive(t *testing.T, metrics *observe.Metrics, want float64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(metrics.TCPActive) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("active %v want %v", testutil.ToFloat64(metrics.TCPActive), want)
}

func roundTrip(t *testing.T, addr string, payload []byte) protocol.Ack {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	framed, err := frame.Encode(payload)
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
