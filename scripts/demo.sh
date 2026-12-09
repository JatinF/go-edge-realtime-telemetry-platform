#!/bin/sh
# Two-minute local demo. Binds 127.0.0.1 only. Synthetic devices only.
# This script has not been executed on the authoring workstation unless the
# README measured-results section says a binary demo was run.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$root"
go build -o bin/ ./cmd/...
cloud=bin/cloud-receiver
gateway=bin/gateway
sim=bin/device-simulator
if [ -f bin/cloud-receiver.exe ]; then
  cloud=bin/cloud-receiver.exe
  gateway=bin/gateway.exe
  sim=bin/device-simulator.exe
fi
"$cloud" -http 127.0.0.1:9800 -db "${TMPDIR:-/tmp}/edge-demo-cloud.db" &
cloud_pid=$!
"$gateway" -tcp 127.0.0.1:9701 -udp 127.0.0.1:9702 -http 127.0.0.1:9700 -cloud http://127.0.0.1:9800 -db "${TMPDIR:-/tmp}/edge-demo-edge.db" &
gateway_pid=$!
cleanup() {
  kill "$gateway_pid" "$cloud_pid" 2>/dev/null || true
}
trap cleanup EXIT
sleep 1
"$sim" -transport tcp -tcp 127.0.0.1:9701 -devices 4 -count 20 -per-second 10
curl -fsS http://127.0.0.1:9800/v1/devices/SYN-PU-001/latest
echo
curl -fsS http://127.0.0.1:9700/health/ready
echo
