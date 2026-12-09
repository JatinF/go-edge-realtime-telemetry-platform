// Package storage is the SQLite store-and-forward log.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	_ "modernc.org/sqlite"
)

const (
	StatePending   = "PENDING"
	StateInFlight  = "IN_FLIGHT"
	StateDelivered = "DELIVERED"
	StateRejected  = "REJECTED"
)

// timeLayout is fixed width so text comparisons match time order.
const timeLayout = "2006-01-02T15:04:05.000000000Z07:00"

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

// ErrDuplicate means device_id and sequence were already stored.
var ErrDuplicate = errors.New("duplicate")

// ErrDiskFull means the configured pending-row limit is reached.
var ErrDiskFull = errors.New("disk full")

// Record is one durable row.
type Record struct {
	ID         string
	DeviceID   string
	Sequence   int64
	Payload    string
	ReceivedAt time.Time
	Attempts   int
	State      string
	Event      telemetry.Event
}

// Store persists events. WAL is enabled. Writes use one immediate transaction at a time.
type Store struct {
	db      *sql.DB
	maxRows int
}

// Open creates the database file and schema. maxRows limits rows that are not yet delivered.
// Delivered rows stay so a replay of the same device and sequence remains a duplicate.
// Those retained rows can still grow the file. Zero maxRows means no pending-row limit.
func Open(path string, maxRows int) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("sqlite path is empty")
	}
	dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One connection keeps the pending-row limit and the claim transaction exact.
	// WAL is still enabled so a later change can add a reader.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, maxRows: maxRows}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) migrate() error {
	if _, err := s.db.Exec(`
CREATE TABLE IF NOT EXISTS pending_events (
    id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    payload TEXT NOT NULL,
    received_at TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    state TEXT NOT NULL DEFAULT 'PENDING',
    UNIQUE(device_id, sequence)
)`); err != nil {
		return err
	}
	var mode string
	if err := s.db.QueryRow(`PRAGMA journal_mode=WAL`).Scan(&mode); err != nil {
		return err
	}
	if !strings.EqualFold(mode, "wal") {
		return fmt.Errorf("journal mode %s", mode)
	}
	_, err := s.db.Exec(`PRAGMA busy_timeout=5000`)
	return err
}

// JournalMode returns the SQLite journal mode.
func (s *Store) JournalMode(ctx context.Context) (string, error) {
	var mode string
	err := s.db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode)
	return mode, err
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Ping checks that the file is open.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// Insert commits one event. The caller may acknowledge TCP only after a nil error
// or ErrDuplicate. ErrDuplicate means an earlier commit already holds the event.
func (s *Store) Insert(ctx context.Context, ev telemetry.Event, received time.Time) error {
	payload, err := marshal(ev)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var existing int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_events WHERE device_id = ? AND sequence = ?`, ev.DeviceID, ev.Sequence).Scan(&existing); err != nil {
		return err
	}
	if existing > 0 {
		return ErrDuplicate
	}
	if s.maxRows > 0 {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_events WHERE state != ?`, StateDelivered).Scan(&n); err != nil {
			return err
		}
		if n >= s.maxRows {
			return ErrDiskFull
		}
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO pending_events (id, device_id, sequence, payload, received_at, attempts, state)
VALUES (?, ?, ?, ?, ?, 0, ?)`,
		ev.Key(), ev.DeviceID, ev.Sequence, payload, formatTime(received), StatePending)
	if err != nil {
		if isUnique(err) {
			return ErrDuplicate
		}
		return err
	}
	return tx.Commit()
}

// Recover returns abandoned in-flight rows to pending. Call it on process start.
func (s *Store) Recover(ctx context.Context) (int64, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE pending_events SET state = ? WHERE state = ?`, StatePending, StateInFlight)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Claim marks a batch in flight and returns it.
func (s *Store) Claim(ctx context.Context, now time.Time, limit int) ([]Record, error) {
	if limit < 1 {
		limit = 1
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, `
SELECT id, device_id, sequence, payload, received_at, attempts, state
FROM pending_events
WHERE state = ? AND (next_retry_at IS NULL OR next_retry_at <= ?)
ORDER BY received_at
LIMIT ?`, StatePending, formatTime(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		rec, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if _, err := tx.ExecContext(ctx, `UPDATE pending_events SET state = ? WHERE id = ?`, StateInFlight, out[i].ID); err != nil {
			return nil, err
		}
		out[i].State = StateInFlight
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// MarkDelivered completes a durable cloud acknowledgment.
func (s *Store) MarkDelivered(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE pending_events SET state = ? WHERE id = ?`, StateDelivered, id)
	return err
}

// MarkRejected stops retrying a payload the cloud refused as invalid.
func (s *Store) MarkRejected(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE pending_events SET state = ? WHERE id = ?`, StateRejected, id)
	return err
}

// Reschedule returns a failed delivery to pending with backoff.
func (s *Store) Reschedule(ctx context.Context, id string, next time.Time) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE pending_events
SET state = ?, attempts = attempts + 1, next_retry_at = ?
WHERE id = ?`, StatePending, formatTime(next), id)
	return err
}

// PendingCount is rows that still need the cloud, including in-flight rows.
func (s *Store) PendingCount(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_events WHERE state IN (?, ?)`, StatePending, StateInFlight).Scan(&n)
	return n, err
}

// CountByState returns one state count.
func (s *Store) CountByState(ctx context.Context, state string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_events WHERE state = ?`, state).Scan(&n)
	return n, err
}

type scanner interface {
	Scan(dest ...any) error
}

func scan(row scanner) (Record, error) {
	var rec Record
	var received string
	if err := row.Scan(&rec.ID, &rec.DeviceID, &rec.Sequence, &rec.Payload, &received, &rec.Attempts, &rec.State); err != nil {
		return Record{}, err
	}
	t, err := time.Parse(time.RFC3339Nano, received)
	if err != nil {
		return Record{}, err
	}
	rec.ReceivedAt = t
	ev, err := telemetry.Parse([]byte(rec.Payload))
	if err != nil {
		return Record{}, err
	}
	rec.Event = ev
	return rec, nil
}

func marshal(ev telemetry.Event) (string, error) {
	raw, err := evJSON(ev)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func isUnique(err error) bool {
	msg := strings.ToUpper(err.Error())
	return strings.Contains(msg, "UNIQUE")
}
