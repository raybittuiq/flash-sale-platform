-- void.lua: called by the refund service BEFORE it refunds or voids a charge, whoever triggers it (a failed
-- Confirm, reconciliation, an Order Worker refusal). One atomic step: write the tombstone so reserve, pin and
-- confirm refuse this reservation, clear the user's active marker if it still points here (so LIMIT never
-- returns a refunded reservation and the user is not locked out), and mark the hold voided.
-- KEYS[1] void:{drop_id}:reservation_id   KEYS[2] active:{drop_id}:user_id   KEYS[3] hold record
-- ARGV[1] reservation_id   ARGV[2] tombstone lifetime seconds (at least the drop length, default 86400)
-- Returns 1
redis.call('SET', KEYS[1], 1, 'EX', tonumber(ARGV[2]))
if redis.call('GET', KEYS[2]) == ARGV[1] then
    redis.call('DEL', KEYS[2])
end
if redis.call('EXISTS', KEYS[3]) == 1 then
    redis.call('HSET', KEYS[3], 'state', 'voided')
end
return 1
