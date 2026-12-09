# ADR 0002: At-least-once after a local commit

## Status

Accepted. Implemented in `internal/delivery` and `internal/cloudapi`.

## Decision

Events that SQLite has committed are delivered at least once. The cloud stores readings with primary key `(device_id, sequence)` and returns `duplicate` for a replay. The gateway treats `accepted` and `duplicate` as delivered.

This system does not claim exactly-once network delivery. A crash after the cloud stores a batch and before the gateway marks those rows delivered causes a replay. The replay is a duplicate, not a second reading.

A schema rejection is terminal. The row is marked `REJECTED` and is not retried.

## Consequences

Consumers must tolerate duplicates. The unique key is the idempotency control. There is no distributed transaction between the edge disk and the cloud.
