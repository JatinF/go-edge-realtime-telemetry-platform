package security

import (
	"os"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
)

func TestSealOpenReplayAndWindow(t *testing.T) {
	auth := NewDatagramAuth([]byte("lab-secret"), time.Second)
	ev := sim.Sample("SYN-PU-001", 8, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	now := time.Now()
	raw, err := auth.Seal(ev, now)
	if err != nil {
		t.Fatal(err)
	}
	got, err := auth.Open(raw, now)
	if err != nil || got.Key() != ev.Key() {
		t.Fatalf("open %+v %v", got, err)
	}
	if _, err := auth.Open(raw, now); err == nil {
		t.Fatal("replay was accepted")
	}
	stale, err := auth.Seal(sim.Sample("SYN-PU-001", 9, now, nil), now.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Open(stale, now); err == nil {
		t.Fatal("expired datagram was accepted")
	}
	raw[len(raw)-2] ^= 0x1
	fresh := NewDatagramAuth([]byte("lab-secret"), time.Second)
	if _, err := fresh.Open(raw, now); err == nil {
		t.Fatal("tampered datagram was accepted")
	}
}

func TestSequenceTracker(t *testing.T) {
	tr := NewSequenceTracker()
	if tr.OutOfOrder("SYN-PU-001", 5) {
		t.Fatal("first sequence")
	}
	if tr.OutOfOrder("SYN-PU-001", 6) {
		t.Fatal("next sequence")
	}
	if !tr.OutOfOrder("SYN-PU-001", 4) {
		t.Fatal("expected out of order")
	}
	if tr.OutOfOrder("SYN-PU-002", 1) {
		t.Fatal("other device")
	}
}

func TestUntrustedMaterial(t *testing.T) {
	mat, err := WriteLabMaterial(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ServerTLS(mat.ServerCert, mat.ServerKey, mat.CACert); err != nil {
		t.Fatal(err)
	}
	if _, err := ClientTLS(mat.OtherClientCert, mat.OtherClientKey, mat.CACert, "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(mat.ServerCert)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("empty certificate")
	}
}
