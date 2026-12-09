# Benchmarking

Goals below are targets for a test. They are not results. A number in this repository is a result only when `benchmarks/latest.json` contains it and `"recorded": true`.

| Metric | Initial target | Stretch target |
| --- | --- | --- |
| Sustained ingest | 1,000 events/sec | 10,000 events/sec |
| Simulated devices | 100 | 1,000 |
| Local ingestion P95 | under 50 ms | under 20 ms |
| Unbounded queues | zero | zero |
| Data races in tested paths | zero | zero |
| Recovery after a cloud outage | automatic | automatic, with a measured time |

## How a result is recorded

1. Read the processor name, core count, logical processors, and free and total physical memory on the same machine, in the same session.
2. Run `go test -bench=. -benchmem ./...`.
3. Pass the hardware values as `EDGE_HW_CPU`, `EDGE_HW_CORES`, `EDGE_HW_LOGICAL`, `EDGE_HW_MEM_TOTAL_KB`, and `EDGE_HW_MEM_FREE_KB`.
4. Run `EDGE_RECORD_BENCH=1 go test -count=1 -timeout 180s ./tests/load/`.

The record test skips unless `EDGE_RECORD_BENCH=1`, so `go test ./...` and CI do not overwrite the file. The record process is not the race detector. `go test -race ./...` is a separate command. Race instrumentation changes timing, so the recorded rates are from the non-race binary.

The record test writes two samples:

- `in_process_accept`: `gateway.Accept` into SQLite on one connection, no socket, 1000 events, 100 device ids.
- `tcp_loopback`: one TCP connection to `127.0.0.1`, 4-byte big-endian length prefix, ack after the local commit, 300 events, 100 device ids.

Each sample stores the payload size, duration, events per second, and P50/P95/P99 of the per-event latency. The queue capacity is checked before and after the in-process sample and must stay 10,000.

`scripts/benchmark.sh` reads `/proc` on Linux and exits if hardware fields are empty. It does not fill them with placeholders.

## What is not a benchmark result

Docker image size, Kubernetes scheduling, Mosquitto throughput, Grafana screenshots, Prometheus server scrape lag, and `tc netem` loss are not measured by the record test. Do not add them to the JSON.

## Latest run

2026-11-18, same session as `benchmarks/latest.json` and `benchmarks/bench.txt`.

Processor: 11th Gen Intel(R) Core(TM) i7-1185G7 @ 3.00GHz. Cores: 4. Logical processors: 8. Visible memory: 32916868 KB. Free physical memory at the record: 12121748 KB. Go 1.26.4, windows/amd64.

`BenchmarkPersist-8` reported `1633` iterations, `791032 ns/op`, `4164 B/op`, `88 allocs/op`. Dividing 1e9 by 791032 gives 1264 events/sec. That division is not a separate run.

The record file's in-process sample is 1000 events, 100 devices, 252-byte payload, 0.873 s, 1145.914 events/sec, P50 0.53 ms, P95 3.07 ms, P99 5.79 ms. The TCP loopback sample is 300 events, 100 devices, the same payload size, 0.242 s, 1241.048 events/sec, P50 0.50 ms, P95 3.99 ms, P99 5.15 ms.

The benchmark function cancels the gateway context before `Wait`. Deferred `Wait` before `cancel` deadlocks, because deferred calls run in reverse order and the workers leave only when the context is cancelled. The numbers above are from the run after that cleanup order was fixed.

These runs are about a second long. They are not a soak, not 10,000 events/sec, and not 1,000 devices.
