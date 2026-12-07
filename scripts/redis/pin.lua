-- pin.lua: called when checkout starts, before the PSP call. Moves the hold from the expiry index to the
-- pinned index so the reaper can never return the unit while a payment may be in flight.
-- KEYS[1] hold record   KEYS[2] expiry index   KEYS[3] pinned index (member "reservation_id|user_id", score = pin time)
-- KEYS[4] void tombstone
-- ARGV[1] reservation_id   ARGV[2] user_id   ARGV[3] pinned lifetime seconds (86400)
-- Returns {1,"PINNED"} | {1,"ALREADY_PINNED"} | {1,"ALREADY_CONFIRMED"} | {0,"VOIDED"} | {0,"NO_HOLD"}
if redis.call('EXISTS', KEYS[4]) == 1 then
    return {0, "VOIDED"}
end
local member = ARGV[1] .. '|' .. ARGV[2]
if redis.call('HGET', KEYS[1], 'state') == 'confirmed' then
    return {1, "ALREADY_CONFIRMED"}
end
if redis.call('ZSCORE', KEYS[3], member) then
    return {1, "ALREADY_PINNED"}
end
if redis.call('ZREM', KEYS[2], member) == 0 then
    return {0, "NO_HOLD"} -- expired and reaped before checkout started: refuse before any charge
end
local now = redis.call('TIME')[1]
redis.call('ZADD', KEYS[3], now, member)
redis.call('HSET', KEYS[1], 'user', ARGV[2], 'state', 'pending_psp', 'pinned_at', now)
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
return {1, "PINNED"}
