# Reliability

## Guarantee

At-least-once delivery for an event that was committed locally, with idempotent processing in the cloud. Not exactly-once. See `docs/adr/0002-at-least-once.md`.

## When the cloud is down

The TCP path still acks after the SQLite commit. The delivery worker claims pending rows, fails the HTTP call, increments `edge_cloud_retry_total`, and sets `next_retry_at` with exponential backoff and jitter. The base delay is 100 ms. The shift is the attempt, capped at 8. The delay is capped at 30 s. Jitter is uniform in `[d/2, d]`. Receivers keep accepting until the memory queue or the pending-row cap is exhausted.

On startup the worker runs `Recover`, which returns abandoned `IN_FLIGHT` rows to `PENDING`.

## When ingestion exceeds capacity

The gateway queue holds at most 10,000 jobs by default.

| Path | Full-queue behavior |
| --- | --- |
| TCP | Ack `error` is `busy`. The event is not committed. The connection stays up. |
| UDP | The datagram is dropped. `edge_events_dropped_total{protocol="udp",result="queue_full"}` increments. There is no ack. A full worker channel and a full gateway queue are separate counters. |
| MQTT | The callback does not ack. A QoS 1 broker may redeliver. The client also reconnects when the connection drops. |
| Cloud | Retries run on the delivery worker. They do not add goroutines per event. |

`disk_full` is the pending-row cap, not a measurement of free filesystem bytes. Insert checks the existing `(device_id, sequence)` first and returns a duplicate even when the cap is reached. Otherwise, when the count of rows not in `DELIVERED` is at the cap, the insert returns `ErrDiskFull`. Delivered rows remain, so the file can grow after the cap is hit. Zero `maxRows` disables the cap. The benchmark recorder passes zero so the timing run is not cut off by the cap.

## What can be lost

| Condition | Lost? |
| --- | --- |
| UDP never arrives, or arrives after the worker queue is full | Yes. No retransmission in this process. |
| TCP message while the queue is full | Not stored. The sender sees `busy` and can retry. |
| TCP message before the local commit, process crash | Not stored. No ack was sent. |
| Event after the local commit, process crash | Recoverable from SQLite. |
| MQTT payload while busy or disk-full | Not acked, so a session-storing broker can redeliver. |
| MQTT payload that cannot validate | Acked and dropped. Retrying it cannot succeed. |
| Invalid TCP payload | Acked as `invalid` and dropped. |
| Cloud rejects the schema | Marked `REJECTED`. Not retried. |

## Duplicates

The durable identity is `(device_id, sequence)`. A second insert does not create a second row. TCP reports `duplicate: true` with `persisted: true`. The cloud returns `status: duplicate`. MQTT acks a duplicate so the broker can drop its copy.

## MQTT QoS and this store

QoS 1 means the broker keeps the publish until this client acks it. `SetAutoAckDisabled(true)` is set. `ShouldAck` is true for a nil error, `storage.ErrDuplicate`, or `telemetry.ErrInvalid` (including a topic device that does not match the payload). Busy, disk-full, and cancellation are not acked.

`SetCleanSession(false)` asks the broker to keep a session. A broker that does not store the session will not queue QoS 1 publishes while the gateway is disconnected. The local embedded broker used by `go test` and a default Mosquitto lab config are different processes. QoS 1 plus a local ack is still not a cloud delivery.

## Backoff does not block receivers

`Claim` commits before the HTTP post. A failed post reschedules those ids. The listener loops do not wait on that HTTP call.

## Shutdown

The root signal cancels the listeners and the HTTP server, then cancels the gateway context. Workers drain jobs already in the queue with a 2 second background context and commit them. The queue is not grown during shutdown. An accept that is queued and then cancelled still waits up to 2 seconds for the commit result, so a committed event is not reported as rejected.

## Failure tests in this module

`go test` covers cloud outage and recovery, duplicate suppression, a bounded queue, disk-full rejection, an untrusted client certificate, graceful cancel, and a child process killed after a commit. UDP loss in those tests is the full worker queue, not `tc netem`. High latency is a slow HTTP failure path in the delivery tests, not netem. `tests/chaos/netem_test.go` always skips and does not change a host interface.
