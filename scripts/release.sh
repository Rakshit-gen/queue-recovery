#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
version=${1:-}
if [[ ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf '%s\n' 'Usage: scripts/release.sh v0.1.0' >&2
  exit 1
fi
destination="dist/$version"
if [[ -e "$destination" ]]; then
  printf 'Output already exists at %s\n' "$destination" >&2
  exit 1
fi
mkdir -p dist
release_dir=$(mktemp -d "$PWD/dist/.release.XXXXXXXX")
cleanup_queue_recovery_release() { rm -rf -- "$release_dir"; }
trap cleanup_queue_recovery_release EXIT
mkdir "$release_dir/files"
for target in darwin-amd64 darwin-arm64 linux-amd64 linux-arm64; do
  platform=${target%-*}
  architecture=${target#*-}
  name="queue-recovery_${version}_${platform}_${architecture}"
  mkdir "$release_dir/$name"
  CGO_ENABLED=0 GOOS="$platform" GOARCH="$architecture" go build -trimpath -buildvcs=false \
    -ldflags="-s -w -X main.version=$version" -o "$release_dir/$name/queue-recovery" .
  CGO_ENABLED=0 GOOS="$platform" GOARCH="$architecture" go build -trimpath -buildvcs=false \
    -ldflags="-s -w" -o "$release_dir/$name/recovery-example-worker" ./cmd/recovery-example-worker
  cp README.md "$release_dir/$name/"
  mkdir "$release_dir/$name/third-party"
  cp web/vendor/*-LICENSE.txt "$release_dir/$name/third-party/"
  cp -R docs benchmarks scenarios "$release_dir/$name/"
  if [[ -f LICENSE ]]; then
    cp LICENSE "$release_dir/$name/"
  fi
  COPYFILE_DISABLE=1 tar -C "$release_dir" -czf "$release_dir/files/$name.tar.gz" "$name"
done
(
  cd "$release_dir/files"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum ./*.tar.gz > SHA256SUMS
  else
    shasum -a 256 ./*.tar.gz > SHA256SUMS
  fi
)
mv "$release_dir/files" "$destination"
printf 'Built release archives in %s\n' "$destination"
