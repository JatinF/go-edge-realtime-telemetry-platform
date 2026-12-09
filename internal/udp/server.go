// Package udp receives datagrams. It cannot promise that a sent datagram arrived.
package udp

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/ingest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
)

// MaxDatagram is below a typical Ethernet payload so the lab does not rely on IP fragmentation.
const MaxDatagram = 1200

// Server reads datagrams into a bounded worker pool.
// There is no application acknowledgment. A full worker queue discards the datagram.
type Server struct {
	Addr    string
	Ingest  ingest.Accepter
	Metrics *observe.Metrics
	Workers int
	Queue   int
	HMAC    *security.DatagramAuth
	Seen    *security.SequenceTracker
}

// ListenAndServe binds and reads until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	addr, err := net.ResolveUDPAddr("udp", s.Addr)
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, conn)
}

// Serve reads conn until ctx is cancelled.
func (s *Server) Serve(ctx context.Context, conn *net.UDPConn) error {
	defer conn.Close()
	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()
	if s.Workers < 1 {
		s.Workers = 2
	}
	if s.Queue < 1 {
		s.Queue = 256
	}
	if s.Seen == nil {
		s.Seen = security.NewSequenceTracker()
	}
	packets := make(chan []byte, s.Queue)
	var wg sync.WaitGroup
	for i := 0; i < s.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for raw := range packets {
				s.handle(ctx, raw)
			}
		}()
	}
	buf := make([]byte, 2048)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				close(packets)
				wg.Wait()
				return nil
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			close(packets)
			wg.Wait()
			return err
		}
		s.Metrics.Received.WithLabelValues("udp").Inc()
		if n > MaxDatagram {
			s.Metrics.Dropped.WithLabelValues("udp", "oversize").Inc()
			continue
		}
		raw := make([]byte, n)
		copy(raw, buf[:n])
		select {
		case packets <- raw:
		default:
			s.Metrics.Dropped.WithLabelValues("udp", "queue_full").Inc()
		}
	}
}

func (s *Server) handle(ctx context.Context, raw []byte) {
	var ev telemetry.Event
	var err error
	if s.HMAC != nil {
		ev, err = s.HMAC.Open(raw, time.Now())
		if err != nil {
			s.Metrics.Dropped.WithLabelValues("udp", "auth").Inc()
			return
		}
	} else {
		ev, err = telemetry.Parse(raw)
		if err != nil {
			s.Metrics.Dropped.WithLabelValues("udp", "malformed").Inc()
			return
		}
	}
	if s.Seen.OutOfOrder(ev.DeviceID, ev.Sequence) {
		s.Metrics.UDPOutOfOrder.Inc()
	}
	// Gateway.Accept counts a full ingestion queue. UDP has no application ack.
	_ = s.Ingest.Accept(ctx, "udp", ev)
}
