#!/usr/bin/env bash
set -euo pipefail

image=ghcr.io/paoloalbano/grapharrow
reports=release-image-reports
trivy="$RUNNER_TEMP/trivy"
mkdir -p "$reports"

# Export the merged filesystem without starting the container. Docker's image
# archive can omit cross-platform layers when the runner uses containerd.
scan_image() (
  set -euo pipefail
  local platform=$1 reference=$2 output=$3 root container
  root=$(mktemp -d "$RUNNER_TEMP/grapharrow.XXXXXXXX")
  container=
  trap 'if [[ -n "$container" ]]; then docker rm -v "$container" >/dev/null; fi; rm -rf "$root"' EXIT
  container=$(docker create --platform "$platform" "$reference")
  docker export "$container" | tar -xf - -C "$root" --no-same-owner --no-same-permissions
  "$trivy" rootfs --skip-db-update --no-progress --scanners vuln --format json \
    --output "$output" "$root"
)

# Resolve the mutable tag once so both scans refer to the same release.
docker buildx imagetools inspect "$image:latest" --format '{{json .Manifest}}' \
  > "$reports/manifest.json"
"$trivy" image --download-db-only --no-progress

{
  echo "## $image:latest"
  echo "Index: $(jq -er .digest "$reports/manifest.json")"
  echo
  echo '| Platform | Version | Critical | High | Medium | Low | Unknown |'
  echo '|---|---|---:|---:|---:|---:|---:|'
} >> "$GITHUB_STEP_SUMMARY"

for arch in amd64 arm64; do
  digest=$(jq -er --arg arch "$arch" '
    [.manifests[] | select(.platform.os == "linux" and .platform.architecture == $arch)]
    | if length == 1 then .[0].digest | select(test("^sha256:[a-f0-9]{64}$"))
      else error("Expected one linux/" + $arch + " manifest") end
  ' "$reports/manifest.json")
  report="$reports/image-$arch.vulnerabilities.json"
  reference="$image@$digest"
  docker pull --platform "linux/$arch" "$reference"
  version=$(docker image inspect "$reference" | jq -er --arg arch "$arch" '
    .[0] | select(.Os == "linux" and .Architecture == $arch)
    | .Config.Labels["org.opencontainers.image.version"] // "unknown"
  ')
  scan_image "linux/$arch" "$reference" "$report"
  jq -er --arg arch "$arch" --arg version "$version" '
    if (.Results | length) == 0 then error("Empty scan for linux/" + $arch) else . end
    | [.Results[].Vulnerabilities[]?] | unique_by(.VulnerabilityID) as $findings
    | ["linux/" + $arch, $version,
       (["CRITICAL", "HIGH", "MEDIUM", "LOW", "UNKNOWN"][] as $severity
        | [$findings[] | select(.Severity == $severity)] | length)]
    | "| " + (join(" | ")) + " |"
  ' "$report" >> "$GITHUB_STEP_SUMMARY"
done

bash .github/check_trivy_reports.sh "$reports"/*.vulnerabilities.json
