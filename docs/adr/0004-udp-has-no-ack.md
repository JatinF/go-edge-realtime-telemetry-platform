# ADR 0004: UDP has no application ack

## Status

Accepted. Implemented in `internal/udp`.

## Decision

The UDP receiver does not send a datagram back. UDP does not provide reliable delivery, ordering, or a connection. The gateway cannot promise that a transmitted datagram arrived.

Datagrams larger than 1200 bytes are counted as `oversize` and dropped, so the lab does not depend on IP fragmentation. A full worker queue increments `edge_events_dropped_total` with `protocol=udp` and `result=queue_full` and discards the datagram. A full gateway queue is a separate drop, counted inside `Gateway.Accept`, and is not counted a second time by the UDP reader.

Out-of-order sequences increment `edge_udp_out_of_order_total`. They are still eligible to persist. The first sequence for a device is not out of order. A lower sequence does not move the high-water mark backward. An equal sequence is not out of order. The store rejects the duplicate.

## Consequences

Loss, reordering, and silent drops are normal UDP outcomes. Packet loss injected with `tc netem` is not part of the tests on this workstation. `tests/chaos/netem_test.go` skips and does not call `tc`. Do not attach netem to a host interface.
