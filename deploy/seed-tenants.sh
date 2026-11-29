#!/usr/bin/env bash
# Creates demo tenants and API keys in Redis. Safe to run again (overwrites).
# Redis has no disk in the demo, so re-run this after the Redis pod restarts.
#
#   apikey:<sha256 of key>  -> tenant id        (only the hash is stored)
#   tenant:<id>             -> {rate_per_min, burst}   token quota
set -euo pipefail

NS=${NS:-tokenfactory}
redis() { kubectl exec -n "$NS" deploy/redis -- redis-cli "$@" >/dev/null; }
sha256() { printf '%s' "$1" | shasum -a 256 | cut -d' ' -f1; }

add_tenant() { # id api-key tokens-per-minute burst
  local id=$1 key=$2 rate=$3 burst=$4
  redis SET "apikey:$(sha256 "$key")" "$id"
  redis HSET "tenant:$id" rate_per_min "$rate" burst "$burst"
  redis DEL "quota:$id" # start with a full bucket
  echo "tenant $id: key=$key  ${rate} tokens/min, burst ${burst}"
}

# Demo keys: fine to keep in the repo, never use real keys like this.
add_tenant acme   tf-demo-acme   10000 20000   # generous
add_tenant globex tf-demo-globex 600   1000    # small, to show 429s
add_tenant loadtest tf-demo-load 10000000 1000000 # effectively unlimited, for load tests
