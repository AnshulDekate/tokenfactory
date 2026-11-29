-- Token bucket for one tenant. Runs atomically inside Redis: nothing else can
-- happen between reading and updating the bucket, so concurrent requests can't
-- both spend the same tokens.
--
-- KEYS[1] = quota:<tenant>   bucket state {tokens, ts}
-- KEYS[2] = tenant:<tenant>  limits {rate_per_min, burst}
-- ARGV[1] = "reserve" | "settle"
-- ARGV[2] = reserve: tokens to take (> 0)
--           settle:  tokens to give back (reserved - actual; negative = take more)
--
-- Returns {result, wait_ms, tokens_left}
--   result:  1 ok, 0 not enough tokens (wait wait_ms), -1 no quota configured,
--           -2 request is bigger than the whole bucket (can never succeed)

local cfg = redis.call('HMGET', KEYS[2], 'rate_per_min', 'burst')
local rate, burst = tonumber(cfg[1]), tonumber(cfg[2])
if not rate or not burst or rate <= 0 then
  return {-1, 0, 0}
end

-- Redis's own clock: every gateway pod sees the same time.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- Refill for the time since the last call. A missing bucket means "full".
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local last = tonumber(state[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - last) * rate / 60000)

local mode, n = ARGV[1], tonumber(ARGV[2])
local result, wait_ms = 1, 0

if mode == 'reserve' then
  if n > burst then
    result = -2
  elseif tokens >= n then
    tokens = tokens - n
  else
    result = 0
    wait_ms = math.ceil((n - tokens) * 60000 / rate)
  end
else -- settle: may go below zero if a request used more than it reserved
  tokens = math.min(burst, tokens + n)
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
-- Once enough time passes the bucket would be full anyway; let the key expire.
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * 60000 / rate) + 60000)

return {result, wait_ms, math.floor(tokens)}
