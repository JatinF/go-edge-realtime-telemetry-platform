// Package sim generates synthetic device readings.
package sim

import (
	"context"
	"encoding/json"
	"math/rand"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// Sender is one transport. The simulator does not know whether the peer is durable.
type Sender interface {
	Send(ctx context.Context, payload []byte) error
}

// Options controls a synthetic run. Zero values are filled by Run.
type Options struct {
	Devices          int
	Count            int
	PerSecond        float64
	DuplicateEvery   int
	InvalidEvery     int
	DisconnectEvery  int
	DisconnectChance float64
	DelayEvery       int
	Delay            time.Duration
	SpikeEvery       int
	SpikeMultiplier  int
	Now              func() time.Time
	RNG              *rand.Rand
	OnDisconnect     func()
}

// Run emits Count readings, or until ctx is cancelled when Count is 0.
func Run(ctx context.Context, opt Options, send Sender) error {
	if opt.Devices < 1 {
		opt.Devices = 1
	}
	if opt.PerSecond <= 0 {
		opt.PerSecond = 10
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.RNG == nil {
		opt.RNG = rand.New(rand.NewSource(1))
	}
	interval := time.Duration(float64(time.Second) / opt.PerSecond)
	if interval <= 0 {
		interval = time.Millisecond
	}
	seq := map[int]int64{}
	var sent int
	var last []byte
	for {
		if opt.Count > 0 && sent >= opt.Count {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		n := 1
		if opt.SpikeEvery > 0 && opt.SpikeMultiplier > 1 && sent > 0 && sent%opt.SpikeEvery == 0 {
			n = opt.SpikeMultiplier
		}
		for i := 0; i < n; i++ {
			if opt.Count > 0 && sent >= opt.Count {
				return nil
			}
			device := sent % opt.Devices
			id := deviceID(device)
			seq[device]++
			ev := Sample(id, seq[device], opt.Now(), opt.RNG)
			raw, err := json.Marshal(ev)
			if err != nil {
				return err
			}
			payload := raw
			if opt.InvalidEvery > 0 && sent > 0 && sent%opt.InvalidEvery == 0 {
				payload = []byte("{")
			} else if opt.DuplicateEvery > 0 && sent > 0 && sent%opt.DuplicateEvery == 0 && last != nil {
				payload = last
			} else {
				last = append([]byte(nil), raw...)
			}
			if opt.DelayEvery > 0 && opt.Delay > 0 && sent%opt.DelayEvery == 0 {
				timer := time.NewTimer(opt.Delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
			if err := send.Send(ctx, payload); err != nil {
				return err
			}
			sent++
			if opt.OnDisconnect != nil && opt.DisconnectEvery > 0 && sent%opt.DisconnectEvery == 0 {
				opt.OnDisconnect()
			}
			if opt.OnDisconnect != nil && opt.DisconnectChance > 0 && opt.RNG.Float64() < opt.DisconnectChance {
				opt.OnDisconnect()
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			if opt.Count == 0 {
				return ctx.Err()
			}
		case <-timer.C:
		}
	}
}

// Sample builds one in-range reading.
func Sample(device string, sequence int64, now time.Time, rng *rand.Rand) telemetry.Event {
	if rng == nil {
		rng = rand.New(rand.NewSource(sequence))
	}
	return telemetry.Event{
		SchemaVersion: telemetry.SchemaVersion,
		DeviceID:      device,
		Sequence:      sequence,
		Timestamp:     now.UTC().Format(time.RFC3339),
		Measurements: telemetry.Measurements{
			VoltageV:     480 + rng.Float64(),
			CurrentA:     100 + rng.Float64()*10,
			PowerKW:      50 + rng.Float64()*5,
			TemperatureC: 40 + rng.Float64()*10,
		},
		Status: telemetry.StatusNormal,
	}
}

func deviceID(n int) string {
	return "SYN-PU-" + leftPad(n+1)
}

func leftPad(n int) string {
	if n > 999 {
		return itoa(n)
	}
	s := itoa(n)
	for len(s) < 3 {
		s = "0" + s
	}
	return s
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
