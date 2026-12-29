-- pool_system_assign_cas.lua — atomically commit one ILB assignment learning
-- update (and optional http-burst start record) using optimistic learn_ver CAS.
--
-- Single slot:
--   KEYS[1] = {pool:<pid>}:sys:<sid>
--   KEYS[2] = {pool:<pid>}:sys:<sid>:burst_starts (optional, only for http-burst)
-- ARGV[1] = expected_ver (non-negative integer; 0 when absent)
-- ARGV[2] = learn_assignments_micro
-- ARGV[3] = attempt_id
-- ARGV[4] = learn_gamma_micro (optional, empty means unchanged)
-- ARGV[5] = learn_peak_gamma_micro (optional, empty means unchanged)
-- ARGV[6] = now_ms (required when #KEYS >= 2)
-- ARGV[7] = burst_cutoff_ms (required when #KEYS >= 2)
-- ARGV[8] = burst_retention_ttl_ms (required when #KEYS >= 2)
-- Returns 1 on commit, 0 on version conflict, or redis.error_reply.

local expected_ver = tonumber(ARGV[1])
if not expected_ver or expected_ver < 0 or expected_ver % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local attempt_id = ARGV[3] or ''
if attempt_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur_ver_raw = redis.call('HGET', KEYS[1], 'learn_ver')
local cur_ver = tonumber(cur_ver_raw or '0')
if not cur_ver or cur_ver ~= expected_ver then
  return 0
end

local next_ver = cur_ver + 1
redis.call('HSET', KEYS[1],
  'learn_ver', string.format('%.0f', next_ver),
  'learn_assignments_micro', ARGV[2],
  'learn_last_assign_attempt', attempt_id)
if ARGV[4] and ARGV[4] ~= '' then
  redis.call('HSET', KEYS[1], 'learn_gamma_micro', ARGV[4])
end
if ARGV[5] and ARGV[5] ~= '' then
  redis.call('HSET', KEYS[1], 'learn_peak_gamma_micro', ARGV[5])
end

if #KEYS >= 2 and KEYS[2] ~= '' then
  local now_ms = tonumber(ARGV[6])
  local ttl_ms = tonumber(ARGV[8])
  if not now_ms or not ttl_ms or ttl_ms < 1 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  redis.call('ZADD', KEYS[2], now_ms, attempt_id)
  local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[7])
  for _, member in ipairs(expired) do
    if member ~= attempt_id then
      redis.call('ZREM', KEYS[2], member)
    end
  end
  redis.call('PEXPIRE', KEYS[2], ttl_ms)
end

return 1
