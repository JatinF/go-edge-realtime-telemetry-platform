// Package cloudapi is the simulated cloud receiver.
package cloudapi

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	_ "modernc.org/sqlite"
)

// Store is the idempotent reading log. device_id plus sequence is the key.
type Store struct {
	db *sql.DB
}

// Open creates or opens the cloud database.
func Open(path string) (*Store, error) {
	dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if _, err := db.Exec(`
CREATE TABLE IF NOT EXISTS readings (
    device_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    payload TEXT NOT NULL,
    received_at TEXT NOT NULL,
    PRIMARY KEY (device_id, sequence)
)`); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Ping checks the database.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// Save inserts one validated event. A repeated key is a duplicate, not a second row.
func (s *Store) Save(ctx context.Context, ev telemetry.Event) (protocol.Result, error) {
	raw, err := jsonMarshal(ev)
	if err != nil {
		return protocol.Result{}, err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO readings (device_id, sequence, payload, received_at)
VALUES (?, ?, ?, ?)`, ev.DeviceID, ev.Sequence, string(raw), time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		if strings.Contains(strings.ToUpper(err.Error()), "UNIQUE") {
			return protocol.Result{DeviceID: ev.DeviceID, Sequence: ev.Sequence, Status: protocol.StatusDuplicate}, nil
		}
		return protocol.Result{}, err
	}
	return protocol.Result{DeviceID: ev.DeviceID, Sequence: ev.Sequence, Status: protocol.StatusAccepted}, nil
}

// Latest returns the payload with the highest sequence for a device.
func (s *Store) Latest(ctx context.Context, deviceID string) (telemetry.Event, bool, error) {
	var raw string
	err := s.db.QueryRowContext(ctx, `
SELECT payload FROM readings WHERE device_id = ? ORDER BY sequence DESC LIMIT 1`, deviceID).Scan(&raw)
	if err == sql.ErrNoRows {
		return telemetry.Event{}, false, nil
	}
	if err != nil {
		return telemetry.Event{}, false, err
	}
	ev, err := telemetry.Parse([]byte(raw))
	if err != nil {
		return telemetry.Event{}, false, err
	}
	return ev, true, nil
}

// Count returns stored readings.
func (s *Store) Count(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM readings`).Scan(&n)
	return n, err
}
