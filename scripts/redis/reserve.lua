-- reserve.lua: atomically take one unit and create the hold. All keys share the {drop_id} hash tag, so
-- they live in one Redis Cluster slot.
-- KEYS[1] inventory:{drop_id}:item_id     counter
-- KEYS[2] hold:{drop_id}:reservation_id   hold record, a HASH {user, state, psp_id, pinned_at}
-- KEYS[3] holds:{drop_id}:item_id         expiry index (sorted set; member "reservation_id|user_id", score = unix expiry)
-- KEYS[4] drop:{drop_id}:floor            optional safety-stock floor (kill switch); absent = 0
-- KEYS[5] void:{drop_id}:reservation_id   tombstone written when a charge was voided
-- KEYS[6] active:{drop_id}:user_id        the user's current reservation (one unit per user per drop)
-- KEYS[7] drop:{drop_id}:status           "paused" blocks new holds (kill switch, failover re-seed)
-- ARGV[1] hold seconds (600)   ARGV[2] user_id   ARGV[3] reservation_id
-- Returns {1,"OK"} | {1,"ALREADY_HELD"} | {0,"VOIDED"} | {0,"LIMIT",active_reservation_id} | {0,"PAUSED"} | {0,"SOLD_OUT"}
if redis.call('EXISTS', KEYS[5]) == 1 then
    return {0, "VOIDED"}
end
local member = ARGV[3] .. '|' .. ARGV[2]
if redis.call('EXISTS', KEYS[2]) == 1 or redis.call('ZSCORE', KEYS[3], member) then
    return {1, "ALREADY_HELD"}
end

local active = redis.call('GET', KEYS[6])
if active and active ~= ARGV[3] then
    return {0, "LIMIT", active}
end

if redis.call('GET', KEYS[7]) == 'paused' then
    return {0, "PAUSED"}
end

local count = tonumber(redis.call('GET', KEYS[1]))
local floor = tonumber(redis.call('GET', KEYS[4])) or 0
if count == nil or count <= floor then
    return {0, "SOLD_OUT"}
end

redis.call('DECR', KEYS[1])
redis.call('HSET', KEYS[2], 'user', ARGV[2], 'state', 'held')
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[1]) + 120) -- outlives the index score: only the reaper releases
redis.call('SET', KEYS[6], ARGV[3], 'EX', 86400)
redis.call('ZADD', KEYS[3], redis.call('TIME')[1] + tonumber(ARGV[1]), member)
return {1, "OK"}
