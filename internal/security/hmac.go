// Package security covers TLS configuration and the optional UDP authenticator.
package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// ErrAuth means the datagram authenticator rejected the packet.
var ErrAuth = errors.New("datagram auth")

// DatagramAuth is an HMAC and timestamp check for UDP. It is not TLS.
// It does not hide the payload, and a skewed clock rejects fresh packets.
type DatagramAuth struct {
	Secret []byte
	Window time.Duration
	mu     sync.Mutex
	seen   map[string]time.Time
}

// NewDatagramAuth returns an authenticator. Window defaults to 30 seconds.
func NewDatagramAuth(secret []byte, window time.Duration) *DatagramAuth {
	if window <= 0 {
		window = 30 * time.Second
	}
	return &DatagramAuth{Secret: secret, Window: window, seen: map[string]time.Time{}}
}

type envelope struct {
	SentAt string          `json:"sent_at"`
	MAC    string          `json:"mac"`
	Event  telemetry.Event `json:"event"`
}

// Seal builds a datagram. The MAC covers the timestamp and a canonical event encoding.
// The payload stays visible. This is not TLS.
func (a *DatagramAuth) Seal(ev telemetry.Event, sent time.Time) ([]byte, error) {
	body, err := canonicalEvent(ev)
	if err != nil {
		return nil, err
	}
	sentAt := sent.UTC().Format(time.RFC3339Nano)
	env := envelope{SentAt: sentAt, Event: ev, MAC: a.mac(sentAt, body)}
	return json.Marshal(env)
}

// Open checks the window, the MAC, and a short replay cache.
func (a *DatagramAuth) Open(raw []byte, now time.Time) (telemetry.Event, error) {
	if len(raw) == 0 || len(raw) > telemetry.MaxJSONBytes {
		return telemetry.Event{}, ErrAuth
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return telemetry.Event{}, ErrAuth
	}
	sent, err := time.Parse(time.RFC3339Nano, env.SentAt)
	if err != nil {
		return telemetry.Event{}, ErrAuth
	}
	if now.Sub(sent) > a.Window || sent.Sub(now) > a.Window {
		return telemetry.Event{}, fmt.Errorf("%w: window", ErrAuth)
	}
	body, err := canonicalEvent(env.Event)
	if err != nil {
		return telemetry.Event{}, err
	}
	if !hmac.Equal([]byte(env.MAC), []byte(a.mac(env.SentAt, body))) {
		return telemetry.Event{}, fmt.Errorf("%w: mac", ErrAuth)
	}
	if err := env.Event.Validate(); err != nil {
		return telemetry.Event{}, err
	}
	key := env.Event.Key() + "/" + env.SentAt
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.seen[key]; ok {
		return telemetry.Event{}, fmt.Errorf("%w: replay", ErrAuth)
	}
	a.seen[key] = now
	for k, t := range a.seen {
		if now.Sub(t) > a.Window {
			delete(a.seen, k)
		}
	}
	return env.Event, nil
}

func canonicalEvent(ev telemetry.Event) ([]byte, error) {
	raw, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	var again telemetry.Event
	if err := json.Unmarshal(raw, &again); err != nil {
		return nil, err
	}
	return json.Marshal(again)
}

func (a *DatagramAuth) mac(sentAt string, eventJSON []byte) string {
	m := hmac.New(sha256.New, a.Secret)
	_, _ = m.Write([]byte(sentAt))
	_, _ = m.Write([]byte{0})
	_, _ = m.Write(eventJSON)
	return hex.EncodeToString(m.Sum(nil))
}

// SequenceTracker remembers the highest sequence per device.
type SequenceTracker struct {
	mu   sync.Mutex
	last map[string]int64
}

// NewSequenceTracker returns an empty tracker.
func NewSequenceTracker() *SequenceTracker {
	return &SequenceTracker{last: map[string]int64{}}
}

// OutOfOrder reports whether seq is lower than a sequence already seen.
// The first sequence for a device is not out of order. The event is still eligible to persist.
func (t *SequenceTracker) OutOfOrder(device string, seq int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.last[device]
	if !ok || seq > prev {
		t.last[device] = seq
	}
	return ok && seq < prev
}

// ServerTLS requires and verifies client certificates.
func ServerTLS(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	pool, err := poolFrom(clientCAFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}, nil
}

// ClientTLS presents a client certificate and verifies the server against caFile.
func ClientTLS(certFile, keyFile, caFile, serverName string) (*tls.Config, error) {
	pool, err := poolFrom(caFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: serverName,
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func poolFrom(path string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("no certificates in %s", path)
	}
	return pool, nil
}
