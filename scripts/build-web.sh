#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
output=${1:-"_site"}
mkdir -p "$output/data"
cp -R web/. "$output/"
for name in suite jobs engines external failover; do
  cp "benchmarks/$name-arm64.json" "$output/data/"
done
