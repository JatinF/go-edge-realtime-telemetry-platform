# ADR 0001: A TCP ack is a local commit

## Status

Accepted. Implemented in `internal/tcp` and `internal/gateway`.

## Decision

The gateway writes the TCP acknowledgment only after SQLite accepts the row, or after it reports that the same `device_id` and `sequence` are already stored.

`persisted: true` means the event is on local disk. It does not mean the cloud API has it. A duplicate ack uses the same `persisted: true` plus `duplicate: true`.

`busy` means the bounded memory queue refused the event. `disk_full` means the pending-row cap refused a new key. Neither of those is a commit.

## Consequences

Callers that treat the TCP ack as cloud delivery will be wrong during an outage. The delivery worker is the only path that marks a row delivered, and only after the cloud returns `accepted` or `duplicate`.
