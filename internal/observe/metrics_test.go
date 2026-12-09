package observe

import (
	"context"
	"testing"
)

func TestRequiredNamesAndBoundedSpans(t *testing.T) {
	m := New()
	families, err := m.Gatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, f := range families {
		got[f.GetName()] = true
		for _, metric := range f.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "device_id" {
					t.Fatal("device_id is a metric label")
				}
			}
		}
	}
	for _, name := range []string{
		"edge_events_received_total",
		"edge_events_persisted_total",
		"edge_events_delivered_total",
		"edge_events_dropped_total",
		"edge_event_duplicates_total",
		"edge_active_tcp_connections",
		"edge_ingestion_queue_depth",
		"edge_pending_disk_events",
		"edge_cloud_retry_total",
		"edge_ingestion_latency_seconds",
		"edge_delivery_latency_seconds",
	} {
		if !got[name] {
			t.Fatalf("missing %s", name)
		}
	}
	shutdown, ring := InstallTracer(2)
	defer shutdown(context.Background())
	ring.names = []string{"a", "b", "c"}
	if len(ring.Names()) != 3 {
		t.Fatal(len(ring.Names()))
	}
	if err := ring.ExportSpans(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}
