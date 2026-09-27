#!/usr/bin/env bash
# 500 customers (CUST-001..CUST-500) race for 100 tickets, 5 per ticket. Expect 100x 201, 400x 409.
set -euo pipefail
export URL=${URL:-http://localhost:8080}/api/v1/events/EVENT-001
reserve() {
  local c t; c=$(printf 'CUST-%03d' "$1"); t=$(printf 'TKT-%03d' $(( ($1 - 1) % 100 + 1 )))
  curl -s -o /dev/null -w '%{http_code}\n' -X POST "$URL/reservations" -H 'Content-Type: application/json' \
    -d "{\"customerId\":\"$c\",\"ticketId\":\"$t\",\"operationId\":\"op-$1\"}"
}
export -f reserve
seq 500 | xargs -P 200 -n 1 bash -c 'reserve "$1"' _ | sort | uniq -c
echo "availability:"; curl -s "$URL/availability" | grep -o '"availableTickets":[0-9]*'
