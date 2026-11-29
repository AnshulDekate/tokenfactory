#!/usr/bin/env bash
# Run a k6 script as a pod inside the cluster, so it reaches the gateway and the
# models by their Service names (no laptop network hop in the numbers).
#
#   loadtest/k6.sh loadtest/latency.js TARGET=direct VUS=50
set -euo pipefail

script=$1; shift
envs=()
for kv in "$@"; do envs+=(-e "$kv"); done # k6 -e KEY=VALUE

kubectl -n tokenfactory run "k6-$(date +%s)" --rm -i --quiet --restart=Never \
  --image=grafana/k6:1.3.0 --image-pull-policy=IfNotPresent \
  --overrides='{"spec":{"enableServiceLinks":false}}' \
  -- run --quiet ${envs[@]+"${envs[@]}"} - < "$script"
