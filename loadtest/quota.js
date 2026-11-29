// Quota holds under load: many users hammer one small tenant at once.
// globex has 600 tokens/min and a burst of 1000, so in 30 s it can use at most
// 1000 + 600 × 0.5 = 1300 tokens, no matter how many requests arrive together.
// Run it on a full bucket: deploy/seed-tenants.sh resets it.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const tokensUsed = new Counter('tokens_used'); // prompt + completion of every 200
const allowed = new Counter('allowed');
const limited = new Counter('rate_limited');

const BUDGET = 1000 + 600 * 0.5;

export const options = {
  scenarios: { burst: { executor: 'constant-vus', vus: 20, duration: '30s' } },
  thresholds: {
    tokens_used: [`count<=${BUDGET + 10}`], // +10: requests already running at 30 s
    allowed: ['count>0'],
    rate_limited: ['count>0'],
    checks: ['rate==1'],
  },
};

// 429 is the expected answer here, not a failure.
http.setResponseCallback(http.expectedStatuses(200, 429));

export default function () {
  const res = http.post(
    'http://gateway.tokenfactory.svc.cluster.local/v1/chat/completions',
    JSON.stringify({ model: __ENV.MODEL || 'tiny-llama', max_tokens: 64, messages: [{ role: 'user', content: 'hi' }] }),
    { headers: { 'Content-Type': 'application/json', Authorization: 'Bearer tf-demo-globex' } },
  );
  check(res, {
    '200 or 429': (r) => r.status === 200 || r.status === 429,
    '429 says when to retry': (r) => r.status !== 429 || Number(r.headers['Retry-After']) > 0,
  });
  if (res.status === 200) {
    const u = res.json('usage');
    tokensUsed.add(u.prompt_tokens + u.completion_tokens);
    allowed.add(1);
  } else {
    limited.add(1);
  }
}
