# Runbook

This runbook describes the lab process. It does not describe a production install. Helm has not been applied. Docker has not been started on the authoring workstation.

## Ports

| Process | Default | Check |
| --- | --- | --- |
| Gateway health and metrics | `127.0.0.1:9700` | `GET /health/live`, `GET /health/ready`, `GET /metrics` |
| Gateway TCP | `127.0.0.1:9701` | Framed JSON in, framed ack out |
| Gateway UDP | `127.0.0.1:9702` | Datagram in, nothing back |
| Cloud | `127.0.0.1:9800` | `GET /health/ready`, `POST /v1/events/batch` |

Ready means SQLite answered a ping. It does not mean the cloud is reachable from the gateway.

## Cloud outage

`edge_pending_disk_events` stays above zero and `edge_cloud_retry_total` increases. TCP clients can still receive `persisted: true`. Those events are local. When the cloud listens again, the worker delivers without a gateway restart. A gateway restart is still safe: `Recover` puts `IN_FLIGHT` rows back to `PENDING`.

## Queue full

TCP acks include `"error":"busy"`. UDP increments `edge_events_dropped_total`. MQTT stops acking new messages that are only busy. The gauge `edge_ingestion_queue_depth` is the in-memory queue, not the disk backlog.

## Disk cap

TCP acks include `"error":"disk_full"`. The cap is a row count of non-delivered events, default 100,000. It is not a byte quota. Delivered rows are kept so a replay stays a duplicate, and the file can grow after the cap is hit. Free disk space is a separate operating-system problem. This process does not watch it.

## Bad certificate

The TCP server, once TLS files are set, requires and verifies a client certificate. A client that presents an unknown issuer, or that presents no certificate, does not receive an ack. MQTT with `EDGE_MQTT_CA` uses that CA to verify the broker. The cloud client requires both its certificate and `EDGE_CLOUD_CA`.

## Shutdown

Send SIGTERM or interrupt. Listeners stop, HTTP drains for up to 5 seconds, and queued commits finish or hit the 2 second drain limit. Do not expect UDP datagrams in flight to be recovered. They were never acknowledged.

## Crash

If the process dies after a commit, the row is in the SQLite file. The `-wal` and `-shm` files belong next to the database. Copy all three or none. The integration test and `internal/storage` crash test cover reopen. The crash test kills a child process. It is not a container kill.

## Do not

Do not run `tc qdisc` or netem against the workstation's primary interface. The chaos test is a skip. Do not commit `*.pem` or `*.key`. Do not treat a Grafana JSON file as evidence that a dashboard was loaded. `monitoring/grafana/edge-gateway.json` has `"loaded": false`.

## Compose and Helm

`docker compose -f deployments/compose.yaml up` starts nothing, because every service is on profile `lab`. The lab profile has not been started here. Data in that profile is a tmpfs owned by uid 65532, so it disappears with the container. The Helm chart requests a volume claim and sets `fsGroup: 65532`. Rendering it is not an apply. `values.yaml` sets `applied: false`.

## MQTT lab broker

Mosquitto 2 needs `deployments/docker/mosquitto.lab.conf` (`listener 1883`, `allow_anonymous true`). That listener is not TLS. Gateway MQTT TLS is configured with `EDGE_MQTT_CA` and is covered locally by the embedded broker, not by a recorded Mosquitto TLS session.
