package mqtt

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storetest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	moschi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestShouldAckPolicy(t *testing.T) {
	if !ShouldAck(nil) || !ShouldAck(storage.ErrDuplicate) || !ShouldAck(telemetry.ErrInvalid) {
		t.Fatal("durable, duplicate, and invalid payloads should be acked")
	}
	if ShouldAck(gateway.ErrBusy) || ShouldAck(storage.ErrDiskFull) || ShouldAck(context.Canceled) {
		t.Fatal("busy, disk full, and cancellation must stay unacked")
	}
}

func TestHandleRejectsTopicMismatch(t *testing.T) {
	ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	err := handle(context.Background(), rejectAccept{}, "devices/SYN-PU-002/telemetry", raw)
	if !errors.Is(err, telemetry.ErrInvalid) || !ShouldAck(err) {
		t.Fatalf("%v", err)
	}
}

func TestMochiPersistAndDuplicate(t *testing.T) {
	runMQTT(t, brokerURL(t), nil)
}

func TestAgainstMosquitto(t *testing.T) {
	url := os.Getenv("EDGE_MQTT_URL")
	if url == "" {
		t.Skip("EDGE_MQTT_URL is not set; the embedded broker covers this machine")
	}
	runMQTT(t, url, nil)
}

func TestMochiTLS(t *testing.T) {
	mat, err := security.WriteLabMaterial(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := security.ServerTLS(mat.ServerCert, mat.ServerKey, mat.CACert)
	if err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	broker := moschi.New(nil)
	if err := broker.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	if err := broker.AddListener(listeners.NewTCP(listeners.Config{ID: "tls", Address: addr, TLSConfig: serverCfg})); err != nil {
		t.Fatal(err)
	}
	if err := broker.Serve(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	clientTLS, err := security.ClientTLS(mat.ClientCert, mat.ClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	runMQTT(t, "tls://"+addr, clientTLS)
	bad, err := security.ClientTLS(mat.OtherClientCert, mat.OtherClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	opts := pahomqtt.NewClientOptions().AddBroker("tls://" + addr).SetClientID("bad-client").SetTLSConfig(bad).SetConnectRetry(false)
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	if token.WaitTimeout(3*time.Second) && token.Error() == nil {
		client.Disconnect(50)
		t.Fatal("untrusted MQTT client connected")
	}
}

func runMQTT(t *testing.T, url string, tlsCfg *tls.Config) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dbPath := filepath.Join(storetest.Dir(t), "edge.db")
	store, err := storage.Open(dbPath, 100)
	if err != nil {
		t.Fatal(err)
	}
	metrics := observe.New()
	gw := gateway.New(ctx, store, metrics, 2, 16)
	runDone := make(chan struct{})
	cfg := Config{Broker: url, ClientID: "edge-sub", TLS: tlsCfg, Metrics: metrics}
	go func() {
		defer close(runDone)
		_ = Run(ctx, cfg, gw)
	}()
	// Registered after TempDir, so this runs before the temp directory is removed.
	// Windows can keep the SQLite handle for a short time after Close.
	t.Cleanup(func() {
		cancel()
		<-runDone
		gw.Wait()
		_ = store.Close()
	})
	ev := sim.Sample("SYN-PU-001", 6, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
	raw, _ := json.Marshal(ev)
	pub := publisher(t, url, tlsCfg)
	defer pub.Disconnect(100)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		token := pub.Publish("devices/SYN-PU-001/telemetry", 1, false, raw)
		token.WaitTimeout(time.Second)
		n, err := store.CountByState(context.Background(), storage.StatePending)
		if err == nil && n == 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	n, err := store.CountByState(context.Background(), storage.StatePending)
	if err != nil || n != 1 {
		t.Fatalf("pending %d %v", n, err)
	}
	token := pub.Publish("devices/SYN-PU-001/telemetry", 1, false, raw)
	if !token.WaitTimeout(2 * time.Second) {
		t.Fatal("duplicate publish")
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(metrics.Duplicates.WithLabelValues("mqtt")) >= 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("duplicate was stored or not counted")
}

type rejectAccept struct{}

func (rejectAccept) Accept(context.Context, string, telemetry.Event) error {
	return errors.New("should not accept")
}

func brokerURL(t *testing.T) string {
	t.Helper()
	addr := freeAddr(t)
	broker := moschi.New(nil)
	if err := broker.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	if err := broker.AddListener(listeners.NewTCP(listeners.Config{ID: "tcp", Address: addr})); err != nil {
		t.Fatal(err)
	}
	if err := broker.Serve(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	return "tcp://" + addr
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func publisher(t *testing.T, url string, tlsCfg *tls.Config) pahomqtt.Client {
	t.Helper()
	opts := pahomqtt.NewClientOptions().AddBroker(url).SetClientID("pub-lab").SetConnectRetry(false)
	if tlsCfg != nil {
		opts.SetTLSConfig(tlsCfg)
	}
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
		t.Fatalf("publisher connect %v", token.Error())
	}
	return client
}
