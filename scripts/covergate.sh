#!/usr/bin/env bash
# covergate.sh MIN PACKAGE... runs the packages' tests with coverage and fails
# if any package with statements covers less than MIN percent (NFR-13).
# Packages with no tests or no statements yet pass, so the gate is wired now
# and starts to bite in Phase 3, when sched and limiter get code.
set -euo pipefail

min=$1
shift
out=$(go test -race -count=1 -cover "$@")
echo "$out"

fail=0
while IFS= read -r line; do
  pct=$(grep -oE 'coverage: [0-9.]+%' <<<"$line" | grep -oE '[0-9.]+' || true)
  [[ -z $pct ]] && continue
  pkg=$(grep -oE 'github.com/[^[:space:]]+' <<<"$line")
  if awk -v p="$pct" -v m="$min" 'BEGIN { exit !(p < m) }'; then
    echo "coverage gate: $pkg has $pct%, below $min%"
    fail=1
  fi
done <<<"$out"
exit $fail
