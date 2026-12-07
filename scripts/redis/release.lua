-- release.lua: return one unit. Used for a definitive payment failure, by reconciliation (after it has
-- written the void tombstone) and by the reaper for every expired entry. Idempotent: it only acts while
-- the reservation is still in the expiry index or the pinned index, so a confirmed hold is never released
-- and a second call changes nothing.
-- KEYS[1] hold record   KEYS[2] inventory counter   KEYS[3] expiry index   KEYS[4] pinned index
-- KEYS[5] active:{drop_id}:user_id
-- ARGV[1] reservation_id   ARGV[2] user_id
-- Returns {1,"RELEASED"} | {0,"ALREADY_SETTLED"}
local member = ARGV[1] .. '|' .. ARGV[2]
local removed = redis.call('ZREM', KEYS[3], member) + redis.call('ZREM', KEYS[4], member)
if removed == 0 then
    return {0, "ALREADY_SETTLED"}
end
redis.call('DEL', KEYS[1])
if redis.call('GET', KEYS[5]) == ARGV[1] then
    redis.call('DEL', KEYS[5])
end
redis.call('INCR', KEYS[2])
return {1, "RELEASED"}
