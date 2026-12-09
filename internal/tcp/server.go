// Package tcp is the length-prefixed telemetry listener.
package tcp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/frame"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/ingest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/protocol"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// Server accepts concurrent connections and acknowledges only after a local commit.
type Server struct {
	Addr         string
	Ingest       ingest.Accepter
	Metrics      *observe.Metrics
	MaxConns     int
	MaxMessage   int
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	TLS          func(net.Conn) net.Conn

	mu    sync.Mutex
	conns int
}

// ListenAndServe listens until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve accepts on ln and closes it when ctx is done.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if s.MaxMessage <= 0 {
		s.MaxMessage = telemetry.MaxJSONBytes
	}
	if s.MaxConns <= 0 {
		s.MaxConns = 128
	}
	if s.ReadTimeout <= 0 {
		s.ReadTimeout = 5 * time.Second
	}
	if s.WriteTimeout <= 0 {
		s.WriteTimeout = 5 * time.Second
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if !s.acquire() {
			s.Metrics.TCPFails.Inc()
			s.Metrics.Dropped.WithLabelValues("tcp", "connection_limit").Inc()
			_ = conn.Close()
			continue
		}
		if s.TLS != nil {
			conn = s.TLS(conn)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer s.release()
			defer conn.Close()
			s.handle(ctx, conn)
		}()
	}
}

func (s *Server) acquire() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns >= s.MaxConns {
		return false
	}
	s.conns++
	s.Metrics.TCPActive.Set(float64(s.conns))
	return true
}

func (s *Server) release() {
	s.mu.Lock()
	s.conns--
	s.Metrics.TCPActive.Set(float64(s.conns))
	s.mu.Unlock()
}

func (s *Server) handle(ctx context.Context, conn net.Conn) {
	started := time.Now()
	defer func() {
		s.Metrics.TCPConn.Observe(time.Since(started).Seconds())
	}()
	for {
		if ctx.Err() != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(s.ReadTimeout))
		payload, err := frame.Read(conn, s.MaxMessage)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || isTimeout(err) {
				return
			}
			if errors.Is(err, frame.ErrTooLarge) {
				s.Metrics.Received.WithLabelValues("tcp").Inc()
				s.Metrics.Dropped.WithLabelValues("tcp", "oversize").Inc()
			}
			s.Metrics.TCPFails.Inc()
			return
		}
		s.Metrics.Received.WithLabelValues("tcp").Inc()
		ev, err := telemetry.Parse(payload)
		if err != nil {
			s.Metrics.Dropped.WithLabelValues("tcp", "invalid").Inc()
			if err := s.writeAck(conn, protocol.Ack{Persisted: false, Error: "invalid"}); err != nil {
				s.Metrics.TCPFails.Inc()
				return
			}
			continue
		}
		err = s.Ingest.Accept(ctx, "tcp", ev)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		ack := protocol.Ack{DeviceID: ev.DeviceID, Sequence: ev.Sequence}
		switch {
		case err == nil:
			ack.Persisted = true
		case errors.Is(err, storage.ErrDuplicate):
			ack.Persisted = true
			ack.Duplicate = true
		case errors.Is(err, gateway.ErrBusy):
			ack.Error = "busy"
		case errors.Is(err, storage.ErrDiskFull):
			ack.Error = "disk_full"
		default:
			ack.Error = "rejected"
		}
		if err := s.writeAck(conn, ack); err != nil {
			s.Metrics.TCPFails.Inc()
			return
		}
	}
}

func (s *Server) writeAck(conn net.Conn, ack protocol.Ack) error {
	raw, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	framed, err := frame.Encode(raw)
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(s.WriteTimeout))
	_, err = conn.Write(framed)
	return err
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
