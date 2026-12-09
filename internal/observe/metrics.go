// Package observe holds the Prometheus instruments. Device identifiers are not labels.
package observe

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics is the gateway registry.
type Metrics struct {
	Registerer prometheus.Registerer
	Gatherer   prometheus.Gatherer

	Received      *prometheus.CounterVec
	Persisted     *prometheus.CounterVec
	Delivered     prometheus.Counter
	Dropped       *prometheus.CounterVec
	Duplicates    *prometheus.CounterVec
	Retries       prometheus.Counter
	TCPActive     prometheus.Gauge
	TCPFails      prometheus.Counter
	QueueDepth    prometheus.Gauge
	Pending       prometheus.Gauge
	Ingest        *prometheus.HistogramVec
	Delivery      prometheus.Histogram
	TCPConn       prometheus.Histogram
	UDPOutOfOrder prometheus.Counter
}

// New registers the required instruments on a private registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registerer: reg,
		Gatherer:   reg,
		Received: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edge_events_received_total",
			Help: "Messages a receiver took from the network, labeled by protocol. Device identifiers are not labels.",
		}, []string{"protocol"}),
		Persisted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edge_events_persisted_total",
			Help: "Events committed to the local store, labeled by protocol.",
		}, []string{"protocol"}),
		Delivered: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "edge_events_delivered_total",
			Help: "Events the cloud acknowledged as accepted or duplicate.",
		}),
		Dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edge_events_dropped_total",
			Help: "Events discarded before a durable commit.",
		}, []string{"protocol", "result"}),
		Duplicates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edge_event_duplicates_total",
			Help: "Events whose device and sequence were already stored.",
		}, []string{"protocol"}),
		Retries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "edge_cloud_retry_total",
			Help: "Cloud batch attempts that failed and were scheduled again.",
		}),
		TCPActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "edge_active_tcp_connections",
			Help: "Open TCP telemetry connections.",
		}),
		TCPFails: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "edge_tcp_connection_failures_total",
			Help: "TCP reads or writes that ended in an error.",
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "edge_ingestion_queue_depth",
			Help: "Events waiting in the bounded ingestion queue.",
		}),
		Pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "edge_pending_disk_events",
			Help: "Rows waiting for cloud delivery, including in-flight rows.",
		}),
		Ingest: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "edge_ingestion_latency_seconds",
			Help:    "Time from receiver accept to local commit.",
			Buckets: prometheus.DefBuckets,
		}, []string{"protocol"}),
		Delivery: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "edge_delivery_latency_seconds",
			Help:    "Time for one cloud batch attempt.",
			Buckets: prometheus.DefBuckets,
		}),
		TCPConn: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "edge_tcp_connection_duration_seconds",
			Help:    "How long a TCP telemetry connection stayed open.",
			Buckets: prometheus.DefBuckets,
		}),
		UDPOutOfOrder: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "edge_udp_out_of_order_total",
			Help: "UDP events whose sequence was lower than one already seen for that device. They are still eligible to persist.",
		}),
	}
	reg.MustRegister(
		m.Received, m.Persisted, m.Delivered, m.Dropped, m.Duplicates, m.Retries,
		m.TCPActive, m.TCPFails, m.QueueDepth, m.Pending, m.Ingest, m.Delivery, m.TCPConn,
		m.UDPOutOfOrder,
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewGoCollector(),
	)
	for _, protocol := range []string{"tcp", "udp", "mqtt"} {
		m.Received.WithLabelValues(protocol)
		m.Persisted.WithLabelValues(protocol)
		m.Duplicates.WithLabelValues(protocol)
		m.Ingest.WithLabelValues(protocol)
		for _, result := range []string{"invalid", "queue_full", "disk_full", "oversize", "malformed", "auth", "cancelled", "connection_limit"} {
			m.Dropped.WithLabelValues(protocol, result)
		}
	}
	return m
}
