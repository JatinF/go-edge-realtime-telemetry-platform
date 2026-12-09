# Edge realtime telemetry platform

A Go edge gateway for **synthetic** power-equipment telemetry. It accepts TCP, UDP, and MQTT, commits events to a local SQLite buffer, and forwards them to a small cloud API. A TCP acknowledgment means the event is durable on the gateway. It does not mean the cloud has it.

`SIMULATED_EDGE_NOT_A_BLOOM_SITE`

Device ids look like `SYN-PU-001`. Nothing here connects to field hardware or to a Bloom Energy system. This repository is unaffiliated with Bloom Energy. It is a personal lab, not a production deployment. Helm `applied` is false.

## What problem does this system solve?

An edge computer keeps readings when the network to the cloud is slow, lossy, or down. The gateway validates a fixed JSON schema, rejects duplicates, applies backpressure when the in-memory queue is full, and retries delivery after a restart. The cloud API is idempotent on `device_id` plus `sequence`.

The delivery guarantee is **at-least-once for events that were persisted locally**. It is not exactly-once network delivery.

## Why is Go appropriate for the edge gateway?

The TCP and UDP listeners use the standard `net` package. Each TCP connection runs in a goroutine with read and write deadlines. UDP uses a fixed worker pool and a fixed datagram channel. The ingestion path is a fixed set of workers and a channel whose capacity does not grow. `go test -race` is the check for data races on the paths the tests exercise. SQLite is pure Go (`modernc.org/sqlite`), so the binaries build with `CGO_ENABLED=0`.

## How do TCP, UDP, and MQTT differ here?

| | TCP | UDP | MQTT |
| --- | --- | --- | --- |
| API | `net.Listen` | `net.ListenUDP` | Paho client, QoS 1 |
| Framing | 4-byte big-endian length, then JSON. Bodies over 64 KiB are rejected and not allocated. | One JSON datagram, or an HMAC envelope. Dropped above 1200 bytes. | Broker frames the payload. Topics `devices/+/telemetry`, `devices/+/health`, `devices/+/events`. |
| Ack | JSON ack after the local commit, or after a duplicate of that commit. `busy` and `disk_full` are negative acks. | None. The gateway cannot promise that a sent datagram arrived. | `msg.Ack()` only for a commit, a duplicate, or a payload that cannot become valid. |
| Full queue | Ack `busy` | Drop and count | Leave unacked so the broker can redeliver |

MQTT QoS 1 means the broker retains the publish until this client acks. That ack is the local decision above. It is not a cloud ack. `SetCleanSession(false)` asks the broker to keep a session. A broker that does not store the session will not queue QoS 1 traffic while the gateway is disconnected.

## What happens when the cloud is unavailable?

Receivers keep committing to SQLite until the memory queue or the pending-row cap stops them. The delivery worker retries with exponential backoff and jitter (base 100 ms, cap 30 s, shift limited to 8). Restarting the gateway runs `Recover`, which returns abandoned `IN_FLIGHT` rows to `PENDING`. Restarting the cloud lets the same worker deliver those rows. The integration test `TestSimulatedEventSurvivesRestart` covers a stop, a held row, a reopen, and delivery of that row.

## What happens when ingestion exceeds processing capacity?

The queue default is 10,000 events. It is not resized. TCP returns `busy`. UDP drops the datagram and increments `edge_events_dropped_total`. MQTT does not ack a busy message. Cloud retries stay on the delivery worker and do not spawn a goroutine per failed event. The pending-row cap defaults to 100,000 non-delivered rows. A new key past that cap returns `disk_full`. An existing key still returns duplicate. Delivered rows are retained, so the file can grow after the cap. The cap is not a byte measurement.

## Which messages can be lost, and under what conditions?

UDP datagrams can be lost in the network or dropped when the worker queue or the gateway queue is full. There is no retransmission. TCP messages that receive `busy` or `disk_full` are not stored. A crash before the local commit loses that message, and no success ack was sent. A crash after the commit keeps the row. Invalid TCP payloads are acked as `invalid` and dropped. Invalid MQTT payloads are acked and dropped, because a redelivery cannot make them valid. A cloud schema rejection is marked `REJECTED` and is not retried. Out-of-order UDP is counted on `edge_udp_out_of_order_total` and is still stored if it validates and is not a duplicate.

## How are duplicates handled?

The identity is `(device_id, sequence)` in both databases. The second insert does not create a second row. TCP sets `duplicate: true` and `persisted: true`. The cloud returns `status: duplicate`, which the worker treats as delivered. MQTT acks the duplicate.

## How is telemetry secured?

Secrets come from the environment or from mounted files. No private key is committed. `scripts/reject_private_keys.py` rejects PEM private-key markers.

When `EDGE_TLS_CERT` is set, the TCP path is TLS 1.2 or newer and requires a client certificate (`RequireAndVerifyClientCert`). Cloud calls use mTLS when `EDGE_CLIENT_CERT`, `EDGE_CLIENT_KEY`, and `EDGE_CLOUD_CA` are all set. MQTT uses `EDGE_MQTT_CA` to verify the broker. Tests generate ephemeral certificates in a temp directory.

UDP is not TLS. The default is a trusted test network. `EDGE_UDP_HMAC_SECRET` adds HMAC-SHA256, a 30 second window, and a short replay cache. HMAC does not encrypt the payload. A caller with the secret can forge datagrams. Clock skew rejects fresh packets.

The container recipe runs as uid 65532, distroless, read-only root, with data on a writable mount. That image has not been built on the authoring workstation. Docker is not installed there.

## How are latency, throughput, and packet loss measured?

`edge_ingestion_latency_seconds` is the time from queue accept to the local commit. `edge_delivery_latency_seconds` is one cloud batch attempt. `edge_events_dropped_total` counts drops by `protocol` and `result`. Labels are only `protocol` and `result`. Device ids are not labels.

`benchmarks/latest.json` is written only by `EDGE_RECORD_BENCH=1`. It records an in-process SQLite accept sample and a TCP loopback sample, plus the hardware values supplied in that same session. `go test -bench=. -benchmem ./...` is the Go benchmark command. `go test -race ./...` is separate. Race-instrumented timings are not copied into the JSON.

UDP loss in unit tests is a full worker queue. `tests/chaos/netem_test.go` skips. It does not call `tc` and it does not change a host interface. No Grafana screenshot exists. The dashboard file has `"loaded": false`. CPU and memory on that dashboard use the process collector, not node exporter. The OpenTelemetry tracer is an in-process ring. No collector is configured.

## How can another engineer reproduce the demo and the benchmarks?

Requirements: Go 1.26.12. Docker, Mosquitto, Kubernetes, and Prometheus are not required for `go test`.

```powershell
Set-Location F:\agy\github\go-edge-realtime-telemetry-platform
go test ./...
go test -race -count=1 ./...
go vet ./...
go test -bench=. -benchmem ./...
go build -o bin/ .\cmd\...
```

Quickstart, three processes, loopback only:

```powershell
.\bin\cloud-receiver.exe -http 127.0.0.1:9800 -db $env:TEMP\edge-cloud.db
.\bin\gateway.exe -tcp 127.0.0.1:9701 -udp 127.0.0.1:9702 -http 127.0.0.1:9700 -cloud http://127.0.0.1:9800 -db $env:TEMP\edge.db
.\bin\device-simulator.exe -transport tcp -tcp 127.0.0.1:9701 -devices 4 -count 20 -per-second 10
curl.exe http://127.0.0.1:9800/v1/devices/SYN-PU-001/latest
curl.exe http://127.0.0.1:9700/metrics
```

On a Unix shell, `scripts/demo.sh` builds the same three binaries and curls the latest reading. Record a benchmark only with live hardware fields. On Linux, `scripts/benchmark.sh` reads `/proc` and exits if those fields are empty. On Windows, set `EDGE_HW_CPU`, `EDGE_HW_CORES`, `EDGE_HW_LOGICAL`, `EDGE_HW_MEM_TOTAL_KB`, and `EDGE_HW_MEM_FREE_KB` from `Win32_Processor` and `Win32_OperatingSystem`, then:

```powershell
$env:EDGE_RECORD_BENCH = "1"
go test -count=1 -timeout 180s .\tests\load\
```

`docker compose -f deployments/compose.yaml up` starts nothing. Every service is on profile `lab`. `docker compose --profile lab config` only renders the file. The Helm chart is rendered with `helm template`. `values.yaml` sets `applied: false`. Do not treat a template as a cluster.

## Architecture

![Edge gateway: simulated devices, TCP, UDP and MQTT receivers, the gateway and SQLite buffer, monitoring, and the delivery worker posting to the cloud API.](docs/diagrams/sketch-architecture.svg)

![One event from receive to delivered: validation, backpressure, duplicate and pending-cap checks, local commit, and the cloud result.](docs/diagrams/sketch-event-path.svg)

More detail is in [docs/architecture.md](docs/architecture.md), [docs/reliability.md](docs/reliability.md), [docs/threat-model.md](docs/threat-model.md), [docs/benchmarking.md](docs/benchmarking.md), and [docs/runbook.md](docs/runbook.md).

## Layout

`cmd/gateway`, `cmd/device-simulator`, and `cmd/cloud-receiver` are the processes. Protocol code is under `internal/tcp`, `internal/udp`, and `internal/mqtt`. Persistence is `internal/storage`. Delivery is `internal/delivery`. The cloud contract is [api/openapi.yaml](api/openapi.yaml).

## Measured results

Recorded on this workstation on 2026-11-18. These are short runs, not a multi-minute soak, and not a stretch-goal claim.

Hardware, from `Win32_Processor` and `Win32_OperatingSystem` in the same session as `benchmarks/latest.json`: 11th Gen Intel(R) Core(TM) i7-1185G7 @ 3.00GHz, 4 cores, 8 logical processors, 32916868 KB visible memory, 12121748 KB free at the record. `go test` also printed that processor name. Go 1.26.4, windows/amd64, GOMAXPROCS 8.

`go test -bench=. -benchmem ./...` printed:

```text
BenchmarkPersist-8    1633    791032 ns/op    4164 B/op    88 allocs/op
```

791032 ns/op is 1264 events/sec if you divide 1e9 by that figure. That is the same measurement, not a second run. The loop is in-process `gateway.Accept` into SQLite.

`EDGE_RECORD_BENCH=1` wrote `benchmarks/latest.json`:

| Sample | Events | Devices | Payload | Duration | Events/sec | P50 | P95 | P99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| In-process accept | 1000 | 100 | 252 bytes | 0.873 s | 1145.914 | 0.53 ms | 3.07 ms | 5.79 ms |
| TCP loopback, one connection, ack after local commit | 300 | 100 | 252 bytes | 0.242 s | 1241.048 | 0.50 ms | 3.99 ms | 5.15 ms |

On these samples the initial 1,000 events/sec target and the P95 targets (50 ms, and 20 ms) were met. The 10,000 events/sec target was not. The record used 100 device ids, not 1,000. The queue capacity stayed 10,000. The record process was not the race detector.

`go test -race -count=1 -timeout 400s ./...` exited 0 on this tree. The race detector reported no races. The timings above are from a non-race binary. Race instrumentation was not used to produce the events-per-second figures. `go vet ./...` exited 0 on this tree.

Targets remain targets: 10,000 events/sec and 1,000 devices were not measured as achieved.

## Limitations

- Not exactly-once. A crash after the cloud stores a batch and before the gateway marks it delivered is a replay. The cloud returns `duplicate`.
- UDP can lose datagrams. There is no application ack.
- HMAC is not confidentiality and not TLS.
- One SQLite connection serializes writes. WAL is on. Delivered rows are kept, so the pending-row cap does not cap file growth. Free bytes on disk are not measured.
- The OpenTelemetry SDK writes to an in-process ring. No collector has been run.
- GitHub Actions ran the container and broker jobs on commit `f9734d8`, run [48244092170](https://github.com/JatinF/go-edge-realtime-telemetry-platform/actions/runs/48244092170): `docker` built the image, checked `docker compose ... config`, and ran Trivy 0.58.1, which reported 0 CRITICAL, 0 HIGH, 0 MEDIUM and 0 LOW findings in the image and the three Go binaries (7 advisories with no severity score); `mosquitto` ran `./internal/mqtt/` against Eclipse Mosquitto 2; `helm` rendered the chart with `helm template`. Trivy now fails the job on any fixable HIGH or CRITICAL finding.
- Kubernetes (a live cluster), Grafana, a Prometheus server, `docker compose up`, and `tc netem` were not run. Docker and kubectl are not installed on the authoring workstation.
- Compose lab data is a tmpfs. It is not durable across container removal. The Helm chart requests a volume claim and has not been applied.
- MQTT clean session is false. Queued QoS 1 delivery while the gateway is offline depends on the broker storing the session.
- The simulator can emit duplicates, invalid payloads, delay, spikes, and TCP disconnects. Those are flags, not a hardware fault model.
- gRPC is not implemented.

### To reach GO

Each item is a gate this repository has not passed yet. Tick it only with a recorded run.

- [ ] Install the Helm chart on a live Kubernetes cluster with a persistent volume.
- [ ] Run docker compose up with Prometheus and Grafana and record a dashboard.
- [ ] Inject loss and delay with tc netem and measure replay and duplicate counts.
- [ ] Export OpenTelemetry to a running collector.
- [ ] Add TLS on the uplink.

## References

- [Go net package](https://pkg.go.dev/net)
- [Go race detector](https://go.dev/doc/articles/race_detector)
- [Eclipse Mosquitto](https://mosquitto.org/documentation/)
- [SQLite WAL](https://www.sqlite.org/wal.html)
- [OpenTelemetry Go](https://opentelemetry.io/docs/languages/go/)
- [Kubernetes probes](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)
- [GitHub Actions for Go](https://docs.github.com/en/actions/automating-builds-and-tests/building-and-testing-go)

License: MIT. Copyright (c) 2026 Jatinder Singh.
