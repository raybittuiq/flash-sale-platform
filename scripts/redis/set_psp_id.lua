-- set_psp_id.lua: store the PSP-side payment ID on a pinned or confirmed hold (never creates a bare hash).
-- KEYS[1] hold record   ARGV[1] psp_id
-- Returns 1 if stored, 0 if the hold no longer exists
if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
end
redis.call('HSET', KEYS[1], 'psp_id', ARGV[1])
return 1
