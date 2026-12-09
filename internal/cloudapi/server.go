package cloudapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const maxBatch = 500

// Server is the cloud HTTP API.
type Server struct {
	Store   *Store
	Metrics *prometheus.Registry
	Ready   func(context.Context) error
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events/batch", s.batch)
	mux.HandleFunc("GET /v1/devices/{id}/latest", s.latest)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("GET /health/ready", s.ready)
	reg := s.Metrics
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if s.Ready != nil {
		if err := s.Ready(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not-ready"})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) batch(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body"})
		return
	}
	var req protocol.BatchRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "json"})
		return
	}
	if len(req.Events) == 0 || len(req.Events) > maxBatch {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "batch size"})
		return
	}
	resp := protocol.BatchResponse{Results: make([]protocol.Result, 0, len(req.Events))}
	for _, ev := range req.Events {
		if err := ev.Validate(); err != nil {
			resp.Results = append(resp.Results, protocol.Result{
				DeviceID: ev.DeviceID,
				Sequence: ev.Sequence,
				Status:   protocol.StatusRejected,
				Error:    err.Error(),
			})
			continue
		}
		result, err := s.Store.Save(r.Context(), ev)
		if err != nil {
			http.Error(w, "store", http.StatusInternalServerError)
			return
		}
		resp.Results = append(resp.Results, result)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) latest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ev, ok, err := s.Store.Latest(r.Context(), id)
	if err != nil {
		http.Error(w, "store", http.StatusInternalServerError)
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
