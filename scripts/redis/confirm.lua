-- confirm.lua: the payment succeeded. Settles a pinned hold so it can never be released.
-- KEYS[1] hold record   KEYS[2] pinned index   KEYS[3] void tombstone
-- ARGV[1] reservation_id   ARGV[2] user_id   ARGV[3] confirmed lifetime seconds (86400)
-- Returns {1,"CONFIRMED"} | {1,"ALREADY_CONFIRMED"} | {0,"VOIDED"} | {0,"NO_HOLD"}
if redis.call('EXISTS', KEYS[3]) == 1 then
    return {0, "VOIDED"}
end
if redis.call('HGET', KEYS[1], 'state') == 'confirmed' then
    return {1, "ALREADY_CONFIRMED"}
end
local member = ARGV[1] .. '|' .. ARGV[2]
if redis.call('ZREM', KEYS[2], member) == 0 then
    return {0, "NO_HOLD"}
end
redis.call('HSET', KEYS[1], 'user', ARGV[2], 'state', 'confirmed')
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
return {1, "CONFIRMED"}
