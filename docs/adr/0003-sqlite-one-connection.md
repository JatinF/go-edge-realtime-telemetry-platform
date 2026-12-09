# ADR 0003: One SQLite connection

## Status

Accepted. Implemented in `internal/storage`.

## Decision

The gateway opens SQLite with `SetMaxOpenConns(1)` and WAL mode. The pending-row count and the insert run in one transaction, so the cap and the unique key are decided together. The claim of a delivery batch commits before the HTTP post.

WAL is still set, and `PRAGMA journal_mode` must return `wal`. A second connection is not used. The pure-Go driver is `modernc.org/sqlite` (`database/sql` name `sqlite`). `CGO_ENABLED` stays 0.

Timestamps use the fixed layout `2006-01-02T15:04:05.000000000Z07:00` so text order matches time order.

## Consequences

Writes are serialized on one connection. That is a throughput limit and it is visible in the local benchmark. Readers do not run concurrently with the writer inside this process. Delivered rows stay in the table so a replay remains a duplicate. The row cap counts rows whose state is not `DELIVERED`, so the file can still grow. The byte size of the file is not the cap.
