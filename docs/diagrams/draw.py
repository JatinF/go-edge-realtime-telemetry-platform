"""Architecture diagram definitions.

Writes docs/diagrams/sketch-*.svg. Edit the specs here, never the SVGs.
Output is deterministic (seeded jitter).
"""

from pathlib import Path

from sketch import write_all

OUT = Path(__file__).resolve().parent

DIAGRAMS = {
    "sketch-architecture": {
        "title": "Edge gateway: commit locally first, forward later",
        "subtitle": "Synthetic devices (SYN-PU-001...). At-least-once for events that were "
        "persisted locally. SIMULATED_EDGE_NOT_A_BLOOM_SITE.",
        "rows": [
            {
                "label": "Device simulator (cmd/device-simulator)",
                "color": "gray",
                "boxes": [
                    ("dev", "Simulated devices", "voltage · current · power · temperature · status",
                     "white"),
                ],
            },
            {
                "label": "Receivers (127.0.0.1)",
                "color": "blue",
                "boxes": [
                    ("tcp", "TCP :9701", "length-prefixed JSON\nack after local commit", "blue"),
                    ("udp", "UDP :9702", "bounded workers\nno ack", "blue"),
                    ("mqtt", "MQTT", "QoS 1 · manual ack\nafter the local decision", "blue"),
                ],
            },
            {
                "groups": [
                    {
                        "label": "Edge gateway (internal/gateway)",
                        "color": "orange",
                        "frac": 2,
                        "chain": True,
                        "boxes": [
                            ("gw", "Accept", "validate · bound\nqueue 10,000 · 4 workers", "orange"),
                            ("db", "SQLite WAL buffer", "one connection\npending cap 100,000",
                             "yellow"),
                        ],
                    },
                    {
                        "label": "Monitoring",
                        "color": "purple",
                        "frac": 1,
                        "cols": 1,
                        "boxes": [
                            ("obs", "Prometheus + OTel ring", "spans persist · deliver\n"
                             "label: protocol only", "purple"),
                        ],
                    },
                ]
            },
            {
                "groups": [
                    {
                        "label": "Delivery (internal/delivery)",
                        "color": "green",
                        "frac": 1,
                        "cols": 1,
                        "boxes": [
                            ("wk", "Delivery worker", "only cloud client\nbatches · backoff", "green"),
                        ],
                    },
                    {
                        "label": "Cloud (cmd/cloud-receiver :9800)",
                        "color": "green",
                        "frac": 1,
                        "cols": 1,
                        "boxes": [
                            ("cloud", "POST /v1/events/batch", "idempotent save\nlatest reading",
                             "green"),
                        ],
                    },
                ]
            },
        ],
        "edges": [
            ("dev", "tcp", None),
            ("dev", "udp", None),
            ("dev", "mqtt", None),
            ("tcp", "gw", None),
            ("udp", "gw", None),
            ("mqtt", "gw", None),
            ("db", "wk", "claim rows"),
            ("wk", "cloud", "batch"),
        ],
        "notes": [
            "Measured on this workstation: TCP loopback 1,241 events/sec, P95 3.99 ms "
            "(benchmarks/latest.json).",
        ],
    },
    "sketch-event-path": {
        "title": "One event, from receive to delivered",
        "subtitle": "gateway.Accept, storage, and the delivery worker. The TCP ack means "
        "\"committed on this edge box\", not \"seen by the cloud\".",
        "rows": [
            {
                "label": None,
                "chain": True,
                "boxes": [
                    ("val", "Valid schema?", "TCP · UDP · MQTT event", "yellow"),
                    ("q", "Queue has room?", "10,000 slots", "yellow"),
                    ("dup", "device_id + sequence\nalready stored?", None, "yellow"),
                    ("cap", "Under the\npending cap?", "100,000 rows", "yellow"),
                    ("ok", "Committed", "pending row\nTCP ack persisted", "green"),
                ],
            },
            {
                "label": None,
                "boxes": [
                    ("bad", "invalid", "ack persisted=false", "red"),
                    ("busy", "ErrBusy", "backpressure", "red"),
                    ("dd", "duplicate", "ack persisted, duplicate", "gray"),
                    ("full", "ErrDiskFull", "not stored", "red"),
                    ("post", "Worker posts batch", "claims pending rows", "blue"),
                ],
            },
            {
                "label": None,
                "boxes": [
                    ("res", "Cloud result", "per device_id/sequence", "yellow"),
                ],
            },
            {
                "label": None,
                "boxes": [
                    ("retry", "Reschedule", "error or missing\nbackoff · retry metric", "orange"),
                    ("done", "Delivered", "accepted or duplicate", "green"),
                    ("rej", "Rejected", "MarkRejected", "red"),
                ],
            },
        ],
        "edges": [
            ("val", "bad", "no"),
            ("q", "busy", "no"),
            ("dup", "dd", "yes"),
            ("cap", "full", "no"),
            ("ok", "post", None, {"dash": True}),
            ("post", "res", None),
            ("res", "retry", None),
            ("res", "done", None),
            ("res", "rej", None),
        ],
    },
}

if __name__ == "__main__":
    write_all(DIAGRAMS, OUT)
