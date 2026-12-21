#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
run_dir=$(mktemp -d /tmp/queue-recovery.XXXXXXXX)
redis_pid=
app_pid=
cleanup_queue_recovery() {
  if [[ -n "$app_pid" ]]; then
    kill -TERM "$app_pid" 2>/dev/null || true
    wait "$app_pid" 2>/dev/null || true
  fi
  if [[ -n "$redis_pid" ]]; then
    kill "$redis_pid" 2>/dev/null || true
    wait "$redis_pid" 2>/dev/null || true
  fi
  rm -rf -- "$run_dir"
}
trap cleanup_queue_recovery EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
redis-server --port 0 --unixsocket "$run_dir/redis.sock" --unixsocketperm 700 \
  --save "" --appendonly no --dir "$run_dir" > "$run_dir/redis.log" 2>&1 &
redis_pid=$!
for ((attempt = 0; attempt < 100; attempt++)); do
  if redis-cli -s "$run_dir/redis.sock" ping >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
if ! redis-cli -s "$run_dir/redis.sock" ping >/dev/null 2>&1; then
  cat "$run_dir/redis.log" >&2
  exit 1
fi
if [[ ${1:-} == test ]]; then
  shift
  QUEUE_RECOVERY_TEST_REDIS="unix://$run_dir/redis.sock" go test -race "$@" ./...
  exit
fi
go build -o "$run_dir/queue-recovery" .
"$run_dir/queue-recovery" -redis "unix://$run_dir/redis.sock" "$@" &
app_pid=$!
status=0
wait "$app_pid" || status=$?
app_pid=
exit "$status"
