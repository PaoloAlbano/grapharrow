#!/usr/bin/env bash
set -euo pipefail

# Scan both platforms before failing on findings with available fixes.
jq -e -s '
  [.[].Results[].Vulnerabilities[]? |
    select((.Severity == "HIGH" or .Severity == "CRITICAL") and (.FixedVersion // "") != "")]
  | if length == 0 then true else
      error(map("\(.VulnerabilityID) \(.PkgName) \(.InstalledVersion) -> \(.FixedVersion)") | join("\n"))
    end
' "$@"
