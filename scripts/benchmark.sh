#!/bin/sh
# Records a local measurement. Refuses to invent hardware or rates.
# Linux reads /proc. Windows should pass EDGE_HW_* from Win32_Processor and
# Win32_OperatingSystem in the same session, then run the Go test directly.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$root"
go test -bench=. -benchmem ./...
if [ -z "${EDGE_HW_CPU:-}" ] && [ -r /proc/cpuinfo ] && [ -r /proc/meminfo ]; then
  EDGE_HW_CPU=$(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | sed 's/^ //')
  EDGE_HW_CORES=$(awk -F: '/cpu cores/{print $2; exit}' /proc/cpuinfo | sed 's/^ //')
  EDGE_HW_LOGICAL=$(grep -c ^processor /proc/cpuinfo)
  EDGE_HW_MEM_TOTAL_KB=$(awk '/MemTotal/{print $2}' /proc/meminfo)
  EDGE_HW_MEM_FREE_KB=$(awk '/MemAvailable/{print $2}' /proc/meminfo)
  export EDGE_HW_CPU EDGE_HW_CORES EDGE_HW_LOGICAL EDGE_HW_MEM_TOTAL_KB EDGE_HW_MEM_FREE_KB
fi
if [ -z "${EDGE_HW_CPU:-}" ] || [ -z "${EDGE_HW_CORES:-}" ] || [ -z "${EDGE_HW_LOGICAL:-}" ] || [ -z "${EDGE_HW_MEM_TOTAL_KB:-}" ] || [ -z "${EDGE_HW_MEM_FREE_KB:-}" ]; then
  echo "hardware variables are empty; not writing benchmarks/latest.json" >&2
  exit 1
fi
EDGE_RECORD_BENCH=1 go test -count=1 -timeout 180s ./tests/load/
