# ADR 0005: Pure-Go SQLite

## Status

Accepted. The module requires `modernc.org/sqlite` v1.34.5.

## Decision

The database driver is pure Go so the binaries build with `CGO_ENABLED=0` and run in `gcr.io/distroless/static-debian12:nonroot`. The image build has not been executed on the authoring workstation.

The DSN is `file:` plus a slash-normalized path, with `busy_timeout(5000)` and `journal_mode(WAL)`. Open also runs `PRAGMA journal_mode=WAL` and fails if the mode is not `wal`.

## Consequences

There is no `mattn/go-sqlite3` and no C compiler requirement. Behavior of the pure-Go driver is what the tests exercise. A CGO SQLite build is out of scope.
