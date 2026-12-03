#!/usr/bin/env bash
# Fan out uploads to exercise the pipeline under concurrent ingestion.
# Usage: bash scripts/load-test.sh [count] [concurrency]
set -euo pipefail

COUNT="${1:-100}"
PARALLEL="${2:-10}"
API_URL="${API_URL:-http://localhost:3000}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "==> generating $COUNT sample files in $TMP_DIR"
for i in $(seq 1 "$COUNT"); do
  {
    for line in $(seq 1 50); do
      echo "record $i line $line: the quick brown fox jumps over the lazy dog"
    done
  } > "$TMP_DIR/file-$i.txt"
done

echo "==> uploading with concurrency $PARALLEL to $API_URL/api/v1/files"
START=$(date +%s)

seq 1 "$COUNT" | xargs -P "$PARALLEL" -I{} sh -c '
  curl -s -o /dev/null -w "%{http_code}\n" \
    -X POST -F "file=@'"$TMP_DIR"'/file-{}.txt" "'"$API_URL"'/api/v1/files"
' | sort | uniq -c | sed 's/^/    HTTP /'

END=$(date +%s)
echo "==> uploaded $COUNT files in $((END - START))s"
echo "==> check results: curl '$API_URL/api/v1/jobs?limit=5'"
