#!/usr/bin/env bash
#
# Collect JSON results from completed benchmark Jobs.
# Usage: ./collect-results.sh [results-dir]
set -euo pipefail

RESULTS_DIR="${1:-results/latest}"
mkdir -p "$RESULTS_DIR"

NAMESPACE="bench-jobs"

echo "Collecting results from namespace $NAMESPACE..."

for job in $(kubectl get jobs -n "$NAMESPACE" -o jsonpath='{.items[*].metadata.name}'); do
  status=$(kubectl get job "$job" -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}')
  if [[ "$status" == "True" ]]; then
    pod=$(kubectl get pods -n "$NAMESPACE" -l "job-name=$job" \
      -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    if [[ -n "$pod" ]]; then
      output_file="$RESULTS_DIR/${job}.json"
      # JSON is on the last line of output
      kubectl logs -n "$NAMESPACE" "$pod" | tail -1 > "$output_file"
      echo "  $job -> $output_file"
    fi
  else
    echo "  $job: not complete (skipping)"
  fi
done

echo
echo "Merging results..."
# Combine all JSON files into a single array
echo "[" > "$RESULTS_DIR/all-results.json"
first=true
for f in "$RESULTS_DIR"/*.json; do
  [[ "$(basename "$f")" == "all-results.json" ]] && continue
  if $first; then
    first=false
  else
    echo "," >> "$RESULTS_DIR/all-results.json"
  fi
  cat "$f" >> "$RESULTS_DIR/all-results.json"
done
echo "]" >> "$RESULTS_DIR/all-results.json"

echo "Combined results: $RESULTS_DIR/all-results.json"
