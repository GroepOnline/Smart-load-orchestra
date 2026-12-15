-- control_pool_job_meta.lua — record Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
--
-- Single slot: KEYS[1] = {pool:<pid>}:job:<jid>:meta
-- ARGV[1] = now_ms
-- ARGV[2] = job_id
-- Returns 1 or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[2]
if not job_id or job_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
redis.call('HSET', KEYS[1], 'job_id', job_id, 'created_ms', now_ms)
return 1
