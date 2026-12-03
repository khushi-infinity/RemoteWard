#!/usr/bin/env bash
# End-to-end smoke test: upload -> queue -> worker -> Redis -> read API.
set -euo pipefail

API_URL="${API_URL:-http://localhost:3000}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

json_field() {
  node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const v=JSON.parse(s);console.log(process.argv[1].split('.').reduce((o,k)=>o?.[k],v))})" "$1"
}

cat > "$TMP_DIR/sample.txt" <<'EOF'
RemoteWard scalable pipeline sample.
The worker streams this file, hashes it, and counts words.
Queue decoupling keeps the ingestion API fast.
EOF

echo "==> POST $API_URL/api/v1/files"
RESPONSE="$(curl -fsS -X POST -F "file=@$TMP_DIR/sample.txt" "$API_URL/api/v1/files")"
echo "$RESPONSE"
JOB_ID="$(printf '%s' "$RESPONSE" | json_field jobId)"

if [ -z "$JOB_ID" ]; then
  echo "No jobId in response" >&2
  exit 1
fi

echo "==> polling $API_URL/api/v1/jobs/$JOB_ID"
for attempt in $(seq 1 30); do
  JOB="$(curl -fsS "$API_URL/api/v1/jobs/$JOB_ID")"
  STATUS="$(printf '%s' "$JOB" | json_field status)"
  echo "[$attempt] status=$STATUS"

  if [ "$STATUS" = "completed" ]; then
    printf '%s' "$JOB" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>console.log(JSON.stringify(JSON.parse(s),null,2)))"
    exit 0
  fi

  if [ "$STATUS" = "failed" ]; then
    echo "Job failed:" >&2
    printf '%s\n' "$JOB" >&2
    exit 1
  fi

  sleep 1
done

echo "Timed out waiting for the worker" >&2
exit 1
