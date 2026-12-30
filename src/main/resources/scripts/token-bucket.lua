-- KEYS[1]  bucket key, e.g. ratelimit:payments
-- ARGV[1]  capacity (max tokens)
-- ARGV[2]  refill rate, tokens per second
-- ARGV[3]  current time in milliseconds (from the app's Clock)
-- returns  { allowed (1 or 0), retryAfterMillis }

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refillPerSecond = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])

if tokens == nil or ts == nil then
    -- no bucket = a full bucket
    tokens = capacity
    ts = now
end

local elapsed = math.max(0, now - ts)                        -- a slow clock refills nothing
tokens = math.min(capacity, tokens + elapsed * refillPerSecond / 1000)
ts = math.max(ts, now)                                       -- the timestamp never moves backwards

local allowed = 0
local retryAfterMs = 0
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
else
    retryAfterMs = math.ceil((1 - tokens) * 1000 / refillPerSecond)
end

redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(ts))
redis.call('PEXPIRE', key, math.ceil(capacity * 1000 / refillPerSecond) + 1000)

return { allowed, retryAfterMs }