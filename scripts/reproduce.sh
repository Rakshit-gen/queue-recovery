#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
repro_dir=$(mktemp -d /tmp/queue-recovery-repro.XXXXXXXX)
cleanup_queue_recovery_repro() { rm -rf -- "$repro_dir"; }
trap cleanup_queue_recovery_repro EXIT
go build -o "$repro_dir/queue-recovery" .
mode=${1:-external}
if [[ $# -gt 0 ]]; then
  shift
fi
case "$mode" in
  external)
    go build -o "$repro_dir/recovery-example-worker" ./cmd/recovery-example-worker
    "$repro_dir/queue-recovery" external -worker "$repro_dir/recovery-example-worker" "$@"
    ;;
  engines)
    "$repro_dir/queue-recovery" engines "$@"
    ;;
  *)
    printf '%s\n' 'Usage: scripts/reproduce.sh [external|engines] [flags]' >&2
    exit 1
    ;;
esac
