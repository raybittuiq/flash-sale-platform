-- Idempotently return one held unit to inventory (mirrors inventory.releaseScript).
-- KEYS[1] hold, KEYS[2] counter, KEYS[3] expiry index; ARGV[1] reservation id.
local indexed = redis.call('ZREM', KEYS[3], ARGV[1])
local held    = redis.call('DEL', KEYS[1])
if indexed + held == 0 then
    return 0
end
redis.call('INCR', KEYS[2])
return 1
