#!/usr/bin/env bash
set -euo pipefail

case "$1" in
  amd64) platform=64bit; checksum=bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf ;;
  arm64) platform=ARM64; checksum=ab9d51f86e6a5fb936f605faff6b593ac51bc378fff4d3e8b9d58358b9c367c3 ;;
  *) exit 1 ;;
esac
archive="$RUNNER_TEMP/trivy.tar.gz"
curl --fail --location --retry 3 --output "$archive" \
  "https://github.com/aquasecurity/trivy/releases/download/v0.76.2/trivy_0.76.2_Linux-$platform.tar.gz"
printf '%s  %s\n' "$checksum" "$archive" | sha256sum --check
tar -xzf "$archive" --directory "$RUNNER_TEMP" trivy
