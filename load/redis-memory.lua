-- Writes the keys that the antifraud service leaves for a run of payments, one of each per payment. Called by
-- redis-memory.ps1. ARGV: number of the first payment, how many, TTL in seconds.
-- The names, the values and the TTL are those of antifraud/checker.py and velocity.py: change them together.
local first, count, ttl = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
for i = first, first + count - 1 do
    local id = string.format('%08x-0000-7000-8000-%012x', i, i)
    redis.call('SET', 'af:counted:' .. id, 1, 'EX', ttl)
    -- The upper bound: every payment has a merchant of its own, so every payment leaves a counter.
    redis.call('SET', 'af:velocity:' .. (i + 1) .. ':29700000', 1, 'EX', ttl)
    redis.call('SET', 'af:decision:' .. id, '{"paymentId":"' .. id
        .. '","decision":"allow","score":0.0,"reasons":[],"modelVersion":"rules-2"}', 'EX', ttl)
end
return count
