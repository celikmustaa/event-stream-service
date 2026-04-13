#!/usr/bin/env bash
#
# Simple load-test for the HTTP /ingest endpoint.
# Sends concurrent batches and reports throughput.
#
# Usage: ./scripts/loadtest.sh [HOST] [TOTAL_REQUESTS] [CONCURRENCY]
#
# Requires: curl, bash

set -euo pipefail

HOST="${1:-http://localhost:8080}"
TOTAL="${2:-1000}"
CONCURRENCY="${3:-10}"

BATCH='[
  {"match_id":"match-1","timestamp":'$(date +%s%N)',"payload":{"type":"kill","player":"alice"}},
  {"match_id":"match-1","timestamp":'$(date +%s%N)',"payload":{"type":"assist","player":"bob"}},
  {"match_id":"match-2","timestamp":'$(date +%s%N)',"payload":{"type":"item_pickup","player":"charlie"}},
  {"match_id":"match-2","timestamp":'$(date +%s%N)',"payload":{"type":"kill","player":"dave"}},
  {"match_id":"match-3","timestamp":'$(date +%s%N)',"payload":{"type":"assist","player":"eve"}}
]'

echo "=== Event ingest load test ==="
echo "Target:      $HOST/ingest"
echo "Requests:    $TOTAL"
echo "Concurrency: $CONCURRENCY"
echo "Batch size:  5 events per request"
echo "Total events: $((TOTAL * 5))"
echo "=============================="
echo ""

SUCCESS=0
FAIL=0
START=$(date +%s%N)

send_request() {
    local status
    status=$(curl -s -o /dev/null -w "%{http_code}" \
        -X POST "$HOST/ingest" \
        -H "Content-Type: application/json" \
        -d "$BATCH" 2>/dev/null)
    if [ "$status" = "202" ]; then
        echo "OK"
    else
        echo "FAIL:$status"
    fi
}

export -f send_request
export HOST BATCH

RESULTS=$(seq "$TOTAL" | xargs -P "$CONCURRENCY" -I {} bash -c 'send_request')

END=$(date +%s%N)
ELAPSED_NS=$((END - START))
ELAPSED_MS=$((ELAPSED_NS / 1000000))
ELAPSED_S=$(echo "scale=2; $ELAPSED_MS / 1000" | bc)

SUCCESS=$(echo "$RESULTS" | grep -c "^OK$" || true)
FAIL=$(echo "$RESULTS" | grep -c "^FAIL" || true)

RPS=$(echo "scale=1; $SUCCESS / $ELAPSED_S" | bc 2>/dev/null || echo "N/A")
EPS=$(echo "scale=1; ($SUCCESS * 5) / $ELAPSED_S" | bc 2>/dev/null || echo "N/A")

echo ""
echo "=== Results ==="
echo "Duration:         ${ELAPSED_S}s"
echo "Successful:       $SUCCESS / $TOTAL"
echo "Failed:           $FAIL / $TOTAL"
echo "Requests/sec:     $RPS"
echo "Events/sec:       $EPS"
echo "================"
