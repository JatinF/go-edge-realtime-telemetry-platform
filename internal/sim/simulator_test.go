package sim

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

func TestSyntheticShapeDuplicatesAndInvalid(t *testing.T) {
	var got struct {
		payloads [][]byte
		closes   int
	}
	sender := senderFunc(func(_ context.Context, payload []byte) error {
		got.payloads = append(got.payloads, append([]byte(nil), payload...))
		return nil
	})
	err := Run(context.Background(), Options{
		Devices: 3, Count: 4, PerSecond: 1000,
		DuplicateEvery: 2, InvalidEvery: 0,
		OnDisconnect: func() { got.closes++ }, DisconnectEvery: 2,
	}, sender)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.payloads) != 4 {
		t.Fatalf("count %d", len(got.payloads))
	}
	var first telemetry.Event
	if err := json.Unmarshal(got.payloads[0], &first); err != nil {
		t.Fatal(err)
	}
	if first.DeviceID != "SYN-PU-001" || first.SchemaVersion != 1 || first.Status != telemetry.StatusNormal {
		t.Fatalf("%+v", first)
	}
	if string(got.payloads[2]) != string(got.payloads[1]) {
		t.Fatal("expected a duplicate of the previous payload")
	}
	if got.closes == 0 {
		t.Fatal("disconnect callback did not run")
	}
	var bad struct {
		payloads [][]byte
	}
	err = Run(context.Background(), Options{Devices: 1, Count: 2, PerSecond: 1000, InvalidEvery: 1}, senderFunc(func(_ context.Context, payload []byte) error {
		bad.payloads = append(bad.payloads, append([]byte(nil), payload...))
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if string(bad.payloads[1]) != "{" {
		t.Fatalf("invalid payload %s", bad.payloads[1])
	}
}

func TestSpikeStaysWithinCount(t *testing.T) {
	n := 0
	err := Run(context.Background(), Options{
		Devices: 10, Count: 6, PerSecond: 1000,
		SpikeEvery: 2, SpikeMultiplier: 5, DelayEvery: 4, Delay: time.Millisecond,
	}, senderFunc(func(context.Context, []byte) error {
		n++
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Fatalf("sent %d", n)
	}
}

type senderFunc func(context.Context, []byte) error

func (f senderFunc) Send(ctx context.Context, payload []byte) error { return f(ctx, payload) }
