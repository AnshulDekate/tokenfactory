#!/usr/bin/env bash
# The gateway fails open when Redis is down: stop Redis in the middle of a load
# run and check that
#   - requests with a key the gateway has seen keep working (auth cache) and stay
#     fast (circuit breaker), served without a quota check (fail-open);
#   - a key it has never seen is refused (503), never let in unchecked;
#   - every successful request is still billed exactly once (clients = gateway
#     log = ClickHouse), because billing comes from the model's usage, not Redis.
#
# The demo Redis keeps nothing on disk, so it comes back empty: the script
# re-seeds the tenants right away. Requests in that short gap get 401 (Redis is
# up and says "no such key"); they are reported, not hidden.
set -euo pipefail

NS=tokenfactory
URL=${URL:-http://localhost:30080/v1/chat/completions}
KEY=tf-demo-load
WORKERS=${WORKERS:-8}
DOWN_AT=${DOWN_AT:-10}
UP_AT=${UP_AT:-40}
END_AT=${END_AT:-60}
HERE=$(cd "$(dirname "$0")" && pwd)

OUT=$(mktemp -d)
ch() { kubectl -n $NS exec clickhouse-0 -- sh -c "clickhouse-client -u \"\$CLICKHOUSE_USER\" --password \"\$CLICKHOUSE_PASSWORD\" -q \"$1\""; }
BODY='{"model":"tiny-llama","max_tokens":32,"messages":[{"role":"user","content":"tell me about redis"}]}'

# Tenants must exist (the demo Redis loses them on restart), and the gateway
# must have seen the key (so it's in the auth cache) before the outage.
"$HERE/../deploy/seed-tenants.sh" >/dev/null
code=$(curl -s -o /dev/null -w '%{http_code}' "$URL" -H "Authorization: Bearer $KEY" -d "$BODY")
[[ "$code" == 200 ]] || { echo "warm-up request got $code, expected 200"; exit 1; }
sleep 1 # so the warm-up request falls before START and isn't counted

START=$(date +%s)
SINCE=$(date -u -r "$START" +%Y-%m-%dT%H:%M:%SZ)

worker() { # each line: <seconds since start> <http code> <latency s>
  while (( $(date +%s) - START < END_AT )); do
    r=$(curl -s -o /dev/null -w '%{http_code} %{time_total}' "$URL" -H "Authorization: Bearer $1" -d "$BODY" || echo "000 0")
    echo "$(( $(date +%s) - START )) $r"
    [[ "$1" == "$KEY" ]] || sleep 0.5 # the unknown-key prober goes slowly
  done > "$OUT/$2.txt"
}

echo "load: $WORKERS workers for ${END_AT}s, plus a never-seen key; Redis down from ${DOWN_AT}s to ${UP_AT}s"
pids=()
for i in $(seq "$WORKERS"); do worker "$KEY" "worker-$i" & pids+=($!); done
worker tf-never-seen-key unknown & pids+=($!)

sleep "$DOWN_AT"
echo "[$(( $(date +%s) - START ))s] stopping Redis"
kubectl -n $NS scale deploy/redis --replicas=0 >/dev/null
kubectl -n $NS wait --for=delete pod -l app.kubernetes.io/name=redis --timeout=60s >/dev/null 2>&1 || true

sleep $(( UP_AT - ($(date +%s) - START) ))
echo "[$(( $(date +%s) - START ))s] starting Redis"
kubectl -n $NS scale deploy/redis --replicas=1 >/dev/null
kubectl -n $NS rollout status deploy/redis --timeout=60s >/dev/null
"$HERE/../deploy/seed-tenants.sh" >/dev/null
echo "[$(( $(date +%s) - START ))s] Redis back and re-seeded"

wait "${pids[@]}"
echo "[$(( $(date +%s) - START ))s] load finished"
cat "$OUT"/worker-*.txt > "$OUT/known.txt"

phases() { # $1 = file
  awk -v d="$DOWN_AT" -v u="$UP_AT" '
    { ph = ($1 < d) ? "1 before" : ($1 < u) ? "2 during" : "3 after"
      n[ph]++; s[ph] += $3; if ($3 > m[ph]) m[ph] = $3; c[ph, $2]++; codes[$2] = 1 }
    END { for (p in n) { line = sprintf("%s  %-7s requests=%-5d avg=%6.1fms max=%6.1fms  codes:", substr(p,1,1), substr(p,3), n[p], s[p]/n[p]*1000, m[p]*1000)
            for (k in codes) if (c[p, k]) line = line sprintf(" %s×%d", k, c[p, k]); print line } }' "$1" | sort -n | cut -c2-
}
echo
echo "== known key (gateway has seen it)"; phases "$OUT/known.txt"
echo "== never-seen key (must never get 200)"; phases "$OUT/unknown.txt"

CLIENT_OK=$(awk '$2 == 200' "$OUT/known.txt" | wc -l | tr -d ' ')
UNKNOWN_OK=$(awk '$2 == 200' "$OUT/unknown.txt" | wc -l | tr -d ' ')
gwlog() { kubectl -n $NS logs deploy/gateway --since-time="$SINCE"; }
GW_N=$(gwlog | grep 'Completed request' | grep 'tenant=loadtest' | grep -c 'status=200' || true)
GW_UNCHECKED=$(gwlog | grep 'Completed request' | grep 'tenant=loadtest' | grep 'status=200' | grep -c 'quotaChecked=false' || true)
echo
echo "== circuit breaker"
gwlog | grep -E 'Redis (unreachable; circuit open|reachable again; circuit closed)' | sed -E 's/^[0-9/]+ ([0-9:]+) [A-Z]+ /  \1 /; s/ err=.*//' || echo "  (no transitions logged)"
echo "  per-request error lines during the run: $(gwlog | grep -c -E 'Could not look up API key|Quota check unavailable' || true)"

Q="SELECT count() FROM metering.usage_events FINAL WHERE tenant='loadtest' AND status=200 AND ts >= toDateTime($START)"
for _ in $(seq 60); do CH_N=$(ch "$Q"); [[ "$CH_N" == "$GW_N" ]] && break; sleep 2; done

echo
echo "== billing (successful requests)"
echo "  clients (HTTP 200):       $CLIENT_OK"
echo "  gateway log:              $GW_N   (served without a quota check: $GW_UNCHECKED)"
echo "  ClickHouse (FINAL):       $CH_N"
echo "  never-seen key let in:    $UNKNOWN_OK"
echo

if [[ "$CLIENT_OK" == "$GW_N" && "$GW_N" == "$CH_N" && "$UNKNOWN_OK" == 0 && "$GW_UNCHECKED" -gt 0 ]]; then
  echo "PASS: served through the outage, unknown key kept out, every request billed exactly once"
else
  echo "FAIL (raw results in $OUT)"
  exit 1
fi
rm -rf "$OUT"
