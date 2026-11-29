#!/usr/bin/env bash
# Billing survives a Kafka outage: stop Kafka in the middle of a load run, start
# it again, and check that three counts agree:
#   1. what clients saw (HTTP 200s)
#   2. what the gateway recorded ("Completed request" log lines)
#   3. what ClickHouse bills (usage_events FINAL)
# Also shows request latency before / during / after the outage: it should not
# change, because the gateway never waits for Kafka.
#
# Needs: the stack in deploy/, and the loadtest tenant (deploy/seed-tenants.sh).
set -euo pipefail

NS=tokenfactory
URL=${URL:-http://localhost:30080/v1/chat/completions}
KEY=tf-demo-load
WORKERS=${WORKERS:-8}
DOWN_AT=${DOWN_AT:-10}  # seconds after start: stop Kafka
UP_AT=${UP_AT:-40}      #                     start Kafka
END_AT=${END_AT:-60}    #                     stop the load

OUT=$(mktemp -d)
ch() { kubectl -n $NS exec clickhouse-0 -- sh -c "clickhouse-client -u \"\$CLICKHOUSE_USER\" --password \"\$CLICKHOUSE_PASSWORD\" -q \"$1\""; }

START=$(date +%s)
SINCE=$(date -u -r "$START" +%Y-%m-%dT%H:%M:%SZ)
BODY='{"model":"tiny-llama","max_tokens":32,"messages":[{"role":"user","content":"tell me about kafka"}]}'

worker() { # each line: <seconds since start> <http code> <latency s>
  while (( $(date +%s) - START < END_AT )); do
    r=$(curl -s -o /dev/null -w '%{http_code} %{time_total}' "$URL" -H "Authorization: Bearer $KEY" -d "$BODY" || echo "000 0")
    echo "$(( $(date +%s) - START )) $r"
  done > "$OUT/worker-$1.txt"
}

echo "load: $WORKERS workers for ${END_AT}s; Kafka down from ${DOWN_AT}s to ${UP_AT}s"
pids=()
for i in $(seq "$WORKERS"); do worker "$i" & pids+=($!); done

sleep "$DOWN_AT"
echo "[$(( $(date +%s) - START ))s] stopping Kafka"
kubectl -n $NS scale statefulset/kafka --replicas=0 >/dev/null
kubectl -n $NS wait --for=delete pod/kafka-0 --timeout=60s >/dev/null 2>&1 || true

sleep $(( UP_AT - ($(date +%s) - START) ))
echo "[$(( $(date +%s) - START ))s] starting Kafka"
kubectl -n $NS scale statefulset/kafka --replicas=1 >/dev/null

wait "${pids[@]}" # only the workers (a bare `wait` would also wait on kubectl etc.)
echo "[$(( $(date +%s) - START ))s] load finished"
kubectl -n $NS rollout status statefulset/kafka --timeout=120s >/dev/null
cat "$OUT"/worker-*.txt > "$OUT/all.txt"

echo
echo "== latency by phase (the gateway should not slow down while Kafka is down)"
awk -v d="$DOWN_AT" -v u="$UP_AT" '
  { ph = ($1 < d) ? "1 before" : ($1 < u) ? "2 during" : "3 after"; n[ph]++; s[ph] += $3; if ($3 > m[ph]) m[ph] = $3; if ($2 != 200) e[ph]++ }
  END { for (p in n) printf "%s  %-9s requests=%-5d avg=%.0fms max=%.0fms non-200=%d\n", substr(p,1,1), substr(p,3), n[p], s[p]/n[p]*1000, m[p]*1000, e[p] }' "$OUT/all.txt" | sort -n | cut -c2-

CLIENT_OK=$(awk '$2 == 200' "$OUT/all.txt" | wc -l | tr -d ' ')
gwlog() { kubectl -n $NS logs deploy/gateway --since-time="$SINCE"; }
GW=$(gwlog | grep 'Completed request' | grep 'tenant=loadtest' | grep 'status=200' | \
  awk '{for(i=1;i<=NF;i++){split($i,kv,"=");v[kv[1]]=kv[2]} n++; p+=v["promptTokens"]; c+=v["completionTokens"]} END{printf "%d %d %d", n, p, c}')
read -r GW_N GW_P GW_C <<<"$GW"
DROPPED=$(gwlog | grep -c 'Dropped usage event' || true)

# ClickHouse reads Kafka in the background: wait until it has caught up.
Q="SELECT count(), sum(prompt_tokens), sum(completion_tokens) FROM metering.usage_events FINAL WHERE tenant='loadtest' AND status=200 AND ts >= toDateTime($START)"
for _ in $(seq 60); do
  read -r CH_N CH_P CH_C <<<"$(ch "$Q")"
  [[ "$CH_N" == "$GW_N" ]] && break
  sleep 2
done
RAW_N=$(ch "SELECT count() FROM metering.usage_events WHERE tenant='loadtest' AND status=200 AND ts >= toDateTime($START)")

echo
echo "== totals for successful requests"
printf "  %-22s %8s %10s %12s\n" "" requests prompt completion
printf "  %-22s %8s\n" "clients (HTTP 200)" "$CLIENT_OK"
printf "  %-22s %8s %10s %12s\n" "gateway log" "$GW_N" "$GW_P" "$GW_C"
printf "  %-22s %8s %10s %12s\n" "ClickHouse (FINAL)" "$CH_N" "$CH_P" "$CH_C"
echo "  raw rows before dedup: $RAW_N   events dropped by gateway: $DROPPED"
echo

if [[ "$CLIENT_OK" == "$GW_N" && "$GW_N" == "$CH_N" && "$GW_P" == "$CH_P" && "$GW_C" == "$CH_C" ]]; then
  echo "PASS: every successful request was billed exactly once"
else
  echo "FAIL: counts differ (raw results in $OUT)"
  exit 1
fi
rm -rf "$OUT"
