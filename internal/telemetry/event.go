// Package telemetry is the synthetic device reading contract.
package telemetry

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"
)

const SchemaVersion = 1

const (
	StatusNormal  = "NORMAL"
	StatusWarning = "WARNING"
	StatusFault   = "FAULT"
)

// MaxJSONBytes is the TCP application limit. The length prefix is extra.
const MaxJSONBytes = 64 * 1024

var deviceIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// Event is one synthetic power-equipment reading. It is not a field measurement.
type Event struct {
	SchemaVersion int          `json:"schema_version"`
	DeviceID      string       `json:"device_id"`
	Sequence      int64        `json:"sequence"`
	Timestamp     string       `json:"timestamp"`
	Measurements  Measurements `json:"measurements"`
	Status        string       `json:"status"`
}

// Measurements uses lab bounds so a corrupt payload fails validation.
type Measurements struct {
	VoltageV     float64 `json:"voltage_v"`
	CurrentA     float64 `json:"current_a"`
	PowerKW      float64 `json:"power_kw"`
	TemperatureC float64 `json:"temperature_c"`
}

// ErrInvalid is a rejected payload.
var ErrInvalid = errors.New("invalid telemetry")

// Validate checks the lab contract. Bounds are synthetic, not a vendor rating.
func (e Event) Validate() error {
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: schema_version", ErrInvalid)
	}
	if !deviceIDPattern.MatchString(e.DeviceID) {
		return fmt.Errorf("%w: device_id", ErrInvalid)
	}
	if e.Sequence < 0 {
		return fmt.Errorf("%w: sequence", ErrInvalid)
	}
	if _, err := time.Parse(time.RFC3339, e.Timestamp); err != nil {
		return fmt.Errorf("%w: timestamp", ErrInvalid)
	}
	switch e.Status {
	case StatusNormal, StatusWarning, StatusFault:
	default:
		return fmt.Errorf("%w: status", ErrInvalid)
	}
	if err := e.Measurements.validate(); err != nil {
		return err
	}
	return nil
}

func (m Measurements) validate() error {
	checks := []struct {
		name string
		v    float64
		min  float64
		max  float64
	}{
		{"voltage_v", m.VoltageV, 0, 1000},
		{"current_a", m.CurrentA, 0, 10000},
		{"power_kw", m.PowerKW, 0, 100000},
		{"temperature_c", m.TemperatureC, -40, 200},
	}
	for _, c := range checks {
		if math.IsNaN(c.v) || math.IsInf(c.v, 0) || c.v < c.min || c.v > c.max {
			return fmt.Errorf("%w: %s", ErrInvalid, c.name)
		}
	}
	return nil
}

// Parse unmarshals and validates one JSON object.
func Parse(raw []byte) (Event, error) {
	if len(raw) == 0 || len(raw) > MaxJSONBytes {
		return Event{}, fmt.Errorf("%w: size", ErrInvalid)
	}
	var ev Event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return Event{}, fmt.Errorf("%w: json", ErrInvalid)
	}
	if err := ev.Validate(); err != nil {
		return Event{}, err
	}
	return ev, nil
}

// Key is the idempotency identity shared by the gateway and the cloud receiver.
func (e Event) Key() string {
	return fmt.Sprintf("%s/%d", e.DeviceID, e.Sequence)
}
