# Architecture

This repository is a simulated industrial edge gateway. Device identifiers look like `SYN-PU-001`. Readings are synthetic. The process logs `SIMULATED_EDGE_NOT_A_BLOOM_SITE`. It is not a Bloom Energy system and it does not talk to field equipment.

![Edge gateway: simulated devices, TCP, UDP and MQTT receivers, the gateway and SQLite buffer, monitoring, and the delivery worker posting to the cloud API.](diagrams/sketch-architecture.svg)

![One event from receive to delivered: validation, backpressure, duplicate and pending-cap checks, local commit, and the cloud result.](diagrams/sketch-event-path.svg)

| Component | Responsibility | Code |
| --- | --- | --- |
| Device simulator | Synthetic voltage, current, power, temperature, and status | `cmd/device-simulator`, `internal/sim` |
| TCP receiver | Length-prefixed JSON, one goroutine per connection, ack after local commit | `internal/tcp` using `net` |
| UDP receiver | Datagrams, bounded workers, no ack | `internal/udp` using `net` |
| MQTT receiver | QoS 1 subscribe, manual ack after the local decision | `internal/mqtt`, Paho |
| Edge gateway | Validate, bound, deduplicate, commit | `internal/gateway` |
| Local buffer | WAL SQLite, one connection | `internal/storage` |
| Cloud API | Batch ingest, idempotent save, latest reading | `cmd/cloud-receiver`, `internal/cloudapi` |
| Monitoring | Prometheus registry and an in-process OpenTelemetry ring | `internal/observe` |

Receivers call `ingest.Accepter`. They do not open SQLite and they do not post to the cloud. The delivery worker is the only cloud client. It uses the process root context, so cloud retries do not hold a receiver goroutine.

Default binds are `127.0.0.1:9701` (TCP), `127.0.0.1:9702` (UDP), `127.0.0.1:9700` (gateway health), and `127.0.0.1:9800` (cloud). The ingestion queue default is 10,000. The pending-row cap default is 100,000. The gateway starts four workers. The queue is a fixed channel. It is never grown.

OpenTelemetry spans are `persist` and `deliver`. The attribute is `protocol` only. Device identifiers are not span attributes and not Prometheus labels. No OTLP exporter is configured. Startup logs that no collector is configured.

Docker, Helm, Grafana, and the Prometheus server files are packaging. See the README limitations for what has actually been executed.
