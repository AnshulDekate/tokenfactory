# Token Factory

**A drop-in layer that turns self-hosted GPU infrastructure into a metered, OpenAI-compatible LLM API.**

GPUs and Kubernetes give you compute. Selling or sharing that compute as an LLM API also takes a way to publish models, give each team or customer a key, stop anyone from hogging capacity, and bill per token. Token Factory deploys onto your cluster and adds that layer:

- **Publish a model with one YAML file.** A custom Kubernetes operator deploys any OpenAI-compatible model server image (such as vLLM or llama.cpp), keeps it healthy and reports its status.
- **One OpenAI-compatible API for every model.** Customers use the standard OpenAI SDK with their own API key, including streaming.
- **Token budgets per customer.** The gateway rate-limits by tokens per minute, and requests sent at the same moment can't overspend it.
- **Exact per-token billing.** Usage flows through Kafka into ClickHouse and becomes per-customer bills, with every token counted once.

**Measured:**
- **Overhead:** +3–6 ms at p95 for the gateway.
- **Quotas:** held under 16K requests/s.
- **Outages:** bills stayed exact through Kafka and Redis outages, and the gateway kept serving while Redis was down.

Built for GPU clusters; tested on a laptop with a real model (Qwen2.5-0.5B on llama.cpp, CPU) and a fake one for load tests. A model asks for GPUs the standard Kubernetes way (`nvidia.com/gpu` in its resources).

## Architecture

```mermaid
flowchart TB
    client(["Client<br/>OpenAI SDK or curl"])
    subgraph k8s["Kubernetes"]
        gw["Gateway<br/>NodePort 30080"]
        redis[("Redis<br/>API keys and quotas")]
        op["Operator"]
        subgraph models["Models"]
            m1["ModelEndpoint<br/>Deployment + Service"]
        end
        kafka[["Kafka<br/>usage-events"]]
        ch[("ClickHouse<br/>billing")]
        gw -- "auth, reserve, settle" --> redis
        gw -- "proxy, SSE" --> m1
        gw -. "watches ModelEndpoints" .-> m1
        op -- "creates and watches" --> m1
        gw -- "usage event, async" --> kafka
        kafka -- "Kafka engine pulls" --> ch
    end
    client -- "Bearer key" --> gw
```

**One request, step by step**

1. **Auth.** `Authorization: Bearer <key>` → SHA-256 → `GET apikey:<hash>` in Redis → tenant. Only hashes are stored. If Redis is down, keys it confirmed in the last hour are accepted from memory.
2. **Route.** Look up the model name in an in-memory map kept live by an informer on `ModelEndpoint` objects. Unknown → 404, not ready → 503.
3. **Reserve.** Prompt tokens + `max_tokens` are taken from the tenant's bucket in one Lua script. Not enough → 429 with `Retry-After`.
4. **Proxy.** Forward to the model, streaming Server-Sent Events chunk by chunk. The gateway always asks the model for exact usage (`include_usage`) and hides that extra chunk from clients that didn't ask for it.
5. **Settle.** Refund what was reserved but not used. This always runs, even if the client disconnects or the model fails.
6. **Meter.** Drop a usage event into an in-memory buffer and return. It's sent to Kafka in the background.

## Components

| Path | What it is |
|---|---|
| [`operator/`](operator/) | Kubebuilder operator for the `ModelEndpoint` CRD (`serving.tokenfactory.dev/v1alpha1`). |
| [`gateway/`](gateway/) | Go gateway: OpenAI-compatible proxy, auth, quotas and metering. |
| [`llm/`](llm/) | Real model image: llama.cpp's OpenAI-compatible server with Qwen2.5-0.5B-Instruct (4-bit GGUF) built in. |
| [`mocklm/`](mocklm/) | Tiny OpenAI-compatible fake model with fixed, configurable latency, so load tests measure the platform rather than the model. 15 MB image. |
| [`deploy/`](deploy/) | Manifests and scripts for Redis, Kafka, ClickHouse and the gateway. |
| [`loadtest/`](loadtest/) | k6 latency and quota tests, and the Kafka- and Redis-outage tests. |

### The operator

```yaml
apiVersion: serving.tokenfactory.dev/v1alpha1
kind: ModelEndpoint
metadata: {name: tiny-llama, namespace: tokenfactory}
spec:
  model: TinyLlama/TinyLlama-1.1B-Chat-v1.0
  image: mocklm:dev
  replicas: 1
  pricing: {inputMicrosPer1K: 100, outputMicrosPer1K: 400}
```

```
$ kubectl get me -n tokenfactory
NAME         MODEL                                PHASE   READY   DESIRED   AGE
tiny-llama   TinyLlama/TinyLlama-1.1B-Chat-v1.0   Ready   1       1         2h
```

- **What it does.** The reconcile loop is level-triggered and idempotent. It uses `CreateOrUpdate` to drive an owned Deployment and Service to the spec, then derives the status from the Deployment:
  - Phase: `Pending`, `Ready` or `Degraded`.
  - Conditions: `Available`, `Progressing`, `Degraded`.
  - The ready count, and the in-cluster endpoint URL.
- **Drift is reverted.** If someone edits the Deployment by hand, it's changed back on the next event. Owner references make deletion cascade.
- **Narrow API.** The spec is a narrow, validated interface (OpenAPI markers for defaults, ranges and patterns) instead of a raw Deployment.
- **Status updates.** Status is written with a merge patch only when it changed, so there are no conflict errors.
- **RBAC.** Least privilege, generated from markers. It runs in-cluster with leader election.
- **Tests.** 9 envtest specs (89.7% coverage): create, scale, drift revert, a stable `clusterIP`, status transitions, deletion, CRD validation.

### Quotas: reserve, then settle

Each tenant has a token bucket (`rate_per_min`, `burst`) in Redis. One Lua script handles both steps, using Redis's own clock:

- **Reserve** before calling the model: take `prompt + max_tokens`. The script refills the bucket by elapsed time, checks and subtracts atomically, so 50 simultaneous requests can't all pass the check before any of them pays.
- **Settle** afterwards: refund `reserved − actual`, using the exact usage the model reported. The bucket never goes above `burst`.
- **Missing `max_tokens`.** The gateway sets a default (512) and enforces a cap (4096), so every request has a known maximum cost.
- **Estimated vs. exact.** The gateway estimates prompt tokens before the call, by counting words. Settle always uses the model's own count. If a request used more than it reserved (for example because a chat template added tokens), settle takes the difference and the bucket may go below zero. That makes the tenant's next requests wait, so bills are exact and the quota holds over time.

### When Redis is down: fail open, bill exactly

Redis does two jobs, auth and quotas. Neither is needed for billing, which comes from the model's own token counts. So when Redis is unreachable, the gateway keeps serving (`QUOTA_FAIL_MODE=open`, the default):

- **Auth falls back to memory, only for keys it has seen.** Every key Redis confirms is remembered as a hash, for an hour. During an outage those keys still work. A key the gateway never saw gets 503: it can't be verified, so it's never let in. While Redis is up it is always asked first, so revoking a key takes effect immediately, and a revoked key is dropped from memory.
- **Quotas are skipped, not faked.** The request runs without a reservation (`reserved = 0`) and its log line shows `quotaChecked=false`. Settle then *charges* the real usage if Redis is back, and can never refund credit that wasn't reserved.
- **Billing is untouched.** The usage event goes to Kafka with the model's exact counts, as always.
- **A circuit breaker keeps it fast.** A go-redis hook opens after one connection error or timeout. For the next 5 s every Redis call fails instantly instead of waiting for a timeout, then a single probe checks whether Redis is back. Answers like "no such key" never trip it.
  - Without the breaker, an outage costs about 800 ms per request (two timeouts); with it, about 0.25 ms.
  - The outage is logged once, when it starts and when it ends, not once per request.

`QUOTA_FAIL_MODE=closed` refuses requests with 503 instead, for operators who prefer strict enforcement over availability.

### Metering: gateway → Kafka → ClickHouse

```
gateway ──▶ Kafka "usage-events" ──▶ usage_queue ──mv──▶ usage_events ──▶ billing_hourly
            (key = request_id)       (Kafka engine)      (ReplacingMergeTree)  (view, FINAL)
                                          └──mv──▶ usage_errors (unparseable messages)
```

- **Requests never wait for metering.** The franz-go producer buffers up to 20,000 events and sends them in batches every 50 ms. It retries while Kafka is down. If the buffer fills, events are dropped and logged rather than slowing requests or exhausting memory.
- **No duplicates from producer retries.** The producer is idempotent and waits for the broker to acknowledge each batch.
- **No double billing at all.** `usage_events` is a ReplacingMergeTree keyed by `(tenant, hour, request_id)`, so a re-delivered event is stored once. Bills query with `FINAL`, which makes them exact even before background merges run.
- **Prices are frozen into each event.** The price comes from the `ModelEndpoint` at request time, so changing a price never rewrites old bills.
- **Bad messages don't block the pipeline.** With `kafka_handle_error_mode = 'stream'`, they go to `usage_errors` and the queue keeps moving.
- **Clean shutdown.** The gateway waits for in-flight streams, then flushes its event buffer, all within the pod's grace period.

## Results

All tests ran on a MacBook (8 GB RAM) with OrbStack's single-node Kubernetes, with k6 running as a pod inside the cluster.

**Latency.** 50 concurrent users, about 119 requests/s, 0 errors. The baseline calls the model's Service directly. mocklm takes about 370 ms per answer by design (50 ms to the first token, then 32 tokens × 10 ms).

| | Direct to model | Through gateway | Gateway adds |
|---|---|---|---|
| Non-streaming p50 | 372.8 ms | 376.0 ms | +3.2 ms |
| Non-streaming p95 | 377.5 ms | 383.3 ms | +5.8 ms |
| Streaming p50 | 414.3 ms | 417.8 ms | +3.5 ms |
| Time to first token p95 | 54.9 ms | 60.2 ms | +5.3 ms |

That includes an API-key lookup, a Redis reserve, a Redis settle and a Kafka event on every request. ClickHouse billed all 10,129 requests from the run.

**Quota under load.** 20 users hammered a tenant with 600 tokens/min and a burst of 1,000 for 30 s, so its budget was 1,300 tokens.

| | |
|---|---|
| Tokens used | **1,254 of 1,300** |
| Requests allowed | 38 |
| Requests rejected with 429 | 484,431 (about 16,000/s, p95 2.6 ms, all with `Retry-After`) |
| ClickHouse bill | 38 requests, 1,254 tokens: an exact match |

**Billing through a Kafka outage.** 8 users ran for 60 s, and Kafka was scaled to 0 from 10 s to 40 s.

| | Requests | Prompt tokens | Completion tokens |
|---|---|---|---|
| Clients (HTTP 200) | 1,136 | | |
| Gateway log | 1,136 | 4,544 | 36,352 |
| ClickHouse bill | 1,136 | 4,544 | 36,352 |

Latency was the same before, during and after the outage (average 380, 377 and 376 ms), with 0 events dropped. The gateway buffered about 576 events and delivered them when Kafka returned.

**Serving through a Redis outage.** 8 users ran for 60 s, and Redis was scaled to 0 from 10 s to 40 s. A prober sent a key the gateway had never seen, the whole time.

| | Before | Redis down | After |
|---|---|---|---|
| Known key | 184 × 200, avg 377 ms | **563 × 200, avg 388 ms** | 399 × 200, avg 377 ms |
| Never-seen key | 401 | 503, never let in | 401 once Redis is reachable |

- **Billing:** clients, gateway log and ClickHouse all show **1,146 / 1,146 / 1,146**. 754 of those requests ran without a quota check and were still billed exactly.
- **Logging:** the circuit breaker logged the outage once when it started and once when it ended.
- **Recovery:** Redis came back at 40 s, but the breaker's first probe still failed, because the Service took a few seconds to route to the new pod. Known keys kept working from memory meanwhile.

**A real model.** Qwen2.5-0.5B-Instruct (Q4_K_M) on llama.cpp, CPU only, with 4 parallel slots, using about 355 MB of memory. It went from `kubectl apply` to Ready in 14 s. The gateway routed to it without a restart; the operator and gateway needed no changes.

- **Speed.** 4 users, 64-token answers, `temperature: 0`: about 1.8 requests/s (about 115 tokens/s in total), p50 about 2.1 s, 0 errors. Run-to-run noise on a shared laptop CPU (about ±250 ms) is far larger than the gateway's overhead, so the mocklm numbers above are the precise ones.
- **The rest.** Streaming, usage hiding, model-name rewriting and quotas all behave the same. In the quota test, globex used 1,271 of 1,300 tokens. ClickHouse billed the real token counts at the model's own prices, matching k6 exactly.

## Run it

You need: Docker, a local Kubernetes cluster that can use locally built images (OrbStack, Docker Desktop or similar), `kubectl`, Go 1.26 and `make`. k6 is only needed for the load tests, and runs as a pod.

```bash
# 1. Build the images
docker build -t mocklm:dev mocklm/
docker build -t gateway:dev gateway/
make -C operator docker-build IMG=tokenfactory-operator:dev

# 2. The operator and its CRD (runs in tokenfactory-system)
make -C operator deploy IMG=tokenfactory-operator:dev

# 3. Backing services
kubectl apply -f deploy/namespace.yaml
kubectl apply -f deploy/redis.yaml -f deploy/kafka.yaml -f deploy/clickhouse.yaml
kubectl -n tokenfactory rollout status statefulset/kafka statefulset/clickhouse deploy/redis
./deploy/kafka-topics.sh
./deploy/clickhouse-schema.sh

# 4. Gateway, demo tenants, and a model
kubectl apply -f deploy/gateway.yaml
./deploy/seed-tenants.sh
kubectl apply -f operator/config/samples/serving_v1alpha1_modelendpoint.yaml
kubectl -n tokenfactory get me -w     # wait for Ready
```

**A real model** (optional, about 500 MB download):

```bash
mkdir -p models/qwen2.5-0.5b-instruct
curl -L -o models/qwen2.5-0.5b-instruct/qwen2.5-0.5b-instruct-q4_k_m.gguf \
  https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/main/qwen2.5-0.5b-instruct-q4_k_m.gguf
shasum -a 256 models/qwen2.5-0.5b-instruct/*.gguf   # 74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db
docker build -t qwen-llm:dev -f llm/Dockerfile models/qwen2.5-0.5b-instruct
kubectl apply -f deploy/qwen-model.yaml               # clients use "model": "qwen"
```

The gateway is now at `http://localhost:30080` (NodePort 30080). Redis runs without persistence, so re-run `./deploy/seed-tenants.sh` after it restarts.

**Demo tenants**

| Tenant | API key | Quota |
|---|---|---|
| acme | `tf-demo-acme` | 10,000 tokens/min, burst 20,000 |
| globex | `tf-demo-globex` | 600 tokens/min, burst 1,000 (shows 429s) |
| loadtest | `tf-demo-load` | effectively unlimited |

## Try it

```bash
# List models
curl -s localhost:30080/v1/models -H "Authorization: Bearer tf-demo-acme"

# Chat completion (use "qwen" for the real model)
curl -s localhost:30080/v1/chat/completions -H "Authorization: Bearer tf-demo-acme" \
  -d '{"model":"qwen","messages":[{"role":"user","content":"What is a Kubernetes operator?"}]}'

# Streaming
curl -sN localhost:30080/v1/chat/completions -H "Authorization: Bearer tf-demo-acme" \
  -d '{"model":"tiny-llama","stream":true,"messages":[{"role":"user","content":"hello"}]}'

# Scale a model; the gateway picks up the change by itself
kubectl -n tokenfactory patch me tiny-llama --type=merge -p '{"spec":{"replicas":2}}'
```

**The bill**

```bash
kubectl -n tokenfactory exec clickhouse-0 -- sh -c 'clickhouse-client \
  -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  -q "SELECT * FROM metering.billing_hourly ORDER BY hour, tenant FORMAT PrettyCompact"'
```

```
┌─tenant─┬────────────────hour─┬─model──────┬─requests─┬─input_tokens─┬─output_tokens─┬─cost_micros─┬─cost_usd─┐
│ acme   │ 2026-11-29 09:00:00 │ tiny-llama │       10 │           60 │           320 │         134 │ 0.000134 │
│ globex │ 2026-11-29 09:00:00 │ tiny-llama │       14 │           84 │           448 │         187 │ 0.000187 │
└────────┴─────────────────────┴────────────┴──────────┴──────────────┴───────────────┴─────────────┴──────────┘
```

## Tests

```bash
make -C operator test                    # envtest: real API server, no cluster needed
(cd gateway && go test ./...)            # quotas on miniredis, metering on an in-memory Kafka

./loadtest/k6.sh loadtest/latency.js TARGET=direct   # baseline
./loadtest/k6.sh loadtest/latency.js TARGET=gateway  # through the gateway
./loadtest/k6.sh loadtest/latency.js MODEL=qwen TARGET=gateway VUS=4 P95_MS=5000 TTFT_MS=2000
./deploy/seed-tenants.sh && ./loadtest/k6.sh loadtest/quota.js        # MODEL=qwen also works
./loadtest/kafka-outage.sh               # stops Kafka mid-load, checks the bills
./loadtest/redis-outage.sh               # stops Redis mid-load: keeps serving, keeps billing
```

Gateway unit tests worth a look:

- **`TestNoOvershootUnderConcurrency`:** 50 concurrent reservations of 100 tokens against a budget of 1,000. Exactly 10 succeed.
- **`TestRecordNeverBlocksWhenKafkaIsDown`:** 20,050 events with no Kafka. Every call returns immediately, and exactly the 50 over the buffer are dropped.
- **`TestEventMatchesClickHouseColumns`:** the JSON event is the contract with the ClickHouse schema.
- **`TestFailOpenServesAndBillsWhileRedisIsDown`** and **`TestRequestsStayFastDuringOutage`:**
  - With Redis down, known keys get 200 at about 0.25 ms each.
  - Every request is recorded with exact usage.
  - The bucket gets no free credit.
- **`TestRevokedKeyStaysRevokedDuringOutage`:** a key revoked while Redis was up is not let back in from memory during a later outage.
- **`TestProbeClosesItWhenRedisIsBack`:** the circuit breaker's half-open probe. It caught a real bug: go-redis's connection setup (`HELLO`) ran inside the probe and was blocked by it.

## Tech stack

Go 1.26 · Kubebuilder / controller-runtime · client-go dynamic informers · Redis 7 (Lua) · Apache Kafka 4.1 (KRaft) · franz-go · ClickHouse 25.8 · llama.cpp + Qwen2.5-0.5B-Instruct · k6 · Docker (distroless images) · Kubernetes (k3s via OrbStack)
