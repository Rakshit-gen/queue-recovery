#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
output=${1:-"_site"}
mkdir -p "$output/data"
cp web/index.html web/styles.css web/app.js web/chart.js web/model.js "$output/"
for name in suite jobs engines external failover; do
  cp "benchmarks/$name-arm64.json" "$output/data/"
done
