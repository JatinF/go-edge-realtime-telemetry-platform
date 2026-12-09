// Package delivery moves persisted events to the cloud. It does not block receivers.
package delivery

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
)

// Worker polls the local store and posts batches.
type Worker struct {
	Store    *storage.Store
	Metrics  *observe.Metrics
	URL      string
	Client   *http.Client
	Interval time.Duration
	Batch    int
	Base     time.Duration
	Cap      time.Duration
	RNG      *rand.Rand
	mu       sync.Mutex
}

// Run recovers abandoned rows, then delivers until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	if _, err := w.Store.Recover(ctx); err != nil {
		return err
	}
	if w.Interval <= 0 {
		w.Interval = 50 * time.Millisecond
	}
	if w.Batch <= 0 {
		w.Batch = 50
	}
	if w.Base <= 0 {
		w.Base = 100 * time.Millisecond
	}
	if w.Cap <= 0 {
		w.Cap = 30 * time.Second
	}
	if w.Client == nil {
		w.Client = &http.Client{Timeout: 5 * time.Second}
	}
	tick := time.NewTicker(w.Interval)
	defer tick.Stop()
	for {
		if err := w.once(ctx); err != nil && ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func (w *Worker) once(ctx context.Context) error {
	rows, err := w.Store.Claim(ctx, time.Now(), w.Batch)
	if err != nil || len(rows) == 0 {
		return err
	}
	ctx, span := otel.Tracer("edge-gateway").Start(ctx, "deliver")
	defer span.End()
	body := protocol.BatchRequest{}
	for _, row := range rows {
		body.Events = append(body.Events, row.Event)
	}
	start := time.Now()
	resp, err := w.post(ctx, body)
	w.Metrics.Delivery.Observe(time.Since(start).Seconds())
	if err != nil {
		span.SetStatus(codes.Error, "cloud post failed")
		for _, row := range rows {
			next := time.Now().Add(w.backoff(row.Attempts + 1))
			_ = w.Store.Reschedule(ctx, row.ID, next)
			w.Metrics.Retries.Inc()
		}
		return err
	}
	byKey := map[string]protocol.Result{}
	for _, result := range resp.Results {
		byKey[fmt.Sprintf("%s/%d", result.DeviceID, result.Sequence)] = result
	}
	for _, row := range rows {
		result, ok := byKey[row.ID]
		if !ok {
			_ = w.Store.Reschedule(ctx, row.ID, time.Now().Add(w.backoff(row.Attempts+1)))
			w.Metrics.Retries.Inc()
			continue
		}
		switch result.Status {
		case protocol.StatusAccepted, protocol.StatusDuplicate:
			_ = w.Store.MarkDelivered(ctx, row.ID)
			w.Metrics.Delivered.Inc()
		case protocol.StatusRejected:
			_ = w.Store.MarkRejected(ctx, row.ID)
		default:
			_ = w.Store.Reschedule(ctx, row.ID, time.Now().Add(w.backoff(row.Attempts+1)))
			w.Metrics.Retries.Inc()
		}
	}
	if n, err := w.Store.PendingCount(ctx); err == nil {
		w.Metrics.Pending.Set(float64(n))
	}
	return nil
}

func (w *Worker) post(ctx context.Context, body protocol.BatchRequest) (protocol.BatchResponse, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return protocol.BatchResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(w.URL, "/")+"/v1/events/batch", bytes.NewReader(raw))
	if err != nil {
		return protocol.BatchResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := w.Client.Do(req)
	if err != nil {
		return protocol.BatchResponse{}, err
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(res.Body, 2<<20))
	if err != nil {
		return protocol.BatchResponse{}, err
	}
	if res.StatusCode != http.StatusOK {
		return protocol.BatchResponse{}, fmt.Errorf("cloud status %d", res.StatusCode)
	}
	var out protocol.BatchResponse
	if err := json.Unmarshal(payload, &out); err != nil {
		return protocol.BatchResponse{}, err
	}
	return out, nil
}

func (w *Worker) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt
	if shift > 8 {
		shift = 8
	}
	d := w.Base << shift
	if d > w.Cap || d <= 0 {
		d = w.Cap
	}
	w.mu.Lock()
	if w.RNG == nil {
		w.RNG = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	jitter := time.Duration(w.RNG.Int63n(int64(d/2) + 1))
	w.mu.Unlock()
	return d/2 + jitter
}

// TLSClient is an HTTP client that presents mTLS material.
func TLSClient(cfg *tls.Config) *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
}
