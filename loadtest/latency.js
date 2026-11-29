// Latency under load, normal and streaming. Run it twice to see what the
// gateway itself adds:
//   TARGET=gateway  through the gateway (auth + quota + routing + metering)
//   TARGET=direct   straight to the model's Service (the baseline)
// Run with loadtest/k6.sh, which starts k6 inside the cluster.
import http from 'k6/http';
import { check } from 'k6';

const TARGET = __ENV.TARGET || 'gateway';
const VUS = Number(__ENV.VUS || 50);
const MODEL = __ENV.MODEL || 'tiny-llama'; // ModelEndpoint name
const P95_MS = Number(__ENV.P95_MS || 1000); // pass/fail limits (a real model is slower)
const TTFT_MS = Number(__ENV.TTFT_MS || 300);

// Backend model IDs, for calling a model directly (no gateway to rewrite the name).
const backendIDs = {
  'tiny-llama': 'TinyLlama/TinyLlama-1.1B-Chat-v1.0',
  qwen: 'Qwen/Qwen2.5-0.5B-Instruct',
};

const targets = {
  gateway: {
    url: 'http://gateway.tokenfactory.svc.cluster.local/v1/chat/completions',
    model: MODEL, // public name
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer tf-demo-load' },
  },
  direct: {
    url: `http://${MODEL}.tokenfactory.svc.cluster.local:8000/v1/chat/completions`,
    model: backendIDs[MODEL],
    headers: { 'Content-Type': 'application/json' },
  },
};
const t = targets[TARGET];

export const options = {
  scenarios: {
    // VUS users, each sending one request after another for 40 s.
    plain: { executor: 'constant-vus', vus: VUS, duration: '40s', tags: { kind: 'plain' }, env: { STREAM: '0' } },
    stream: { executor: 'constant-vus', vus: VUS, duration: '40s', startTime: '45s', tags: { kind: 'stream' }, env: { STREAM: '1' } },
  },
  // One line per kind in the summary. For streaming, "waiting" (time to first
  // byte) is the time to the first token.
  thresholds: {
    'http_req_duration{kind:plain}': [`p(95)<${P95_MS}`],
    'http_req_duration{kind:stream}': [`p(95)<${P95_MS}`],
    'http_req_waiting{kind:stream}': [`p(95)<${TTFT_MS}`],
    'http_req_failed': ['rate<0.01'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const stream = __ENV.STREAM === '1';
  const body = JSON.stringify({
    model: t.model,
    max_tokens: 64,
    temperature: 0, // same answer every time, so runs are comparable
    stream,
    messages: [{ role: 'user', content: 'tell me about kubernetes operators' }],
  });
  const res = http.post(t.url, body, { headers: t.headers });
  check(res, {
    'status 200': (r) => r.status === 200,
    'has an answer': (r) => (stream ? r.body.includes('[DONE]') : r.body.includes('"choices"')),
  });
}
