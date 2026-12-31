-- pool_system_outcome_cas.lua — atomically commit one ILB outcome learning
-- update using optimistic learn_ver CAS.
--
-- Single slot:
--   KEYS[1] = {pool:<pid>}:sys:<sid>
-- ARGV[1] = expected_ver (non-negative integer; 0 when absent)
-- ARGV[2] = err_streak
-- ARGV[3] = learn_latency_micro
-- ARGV[4] = learn_latency_peak_micro
-- ARGV[5] = learn_cost_micro
-- ARGV[6] = learn_has_outcome ('0' or '1')
-- ARGV[7] = learn_last_outcome_ms
-- ARGV[8] = attempt_id
-- Returns 1 on commit, 0 on version conflict, or redis.error_reply.

local expected_ver = tonumber(ARGV[1])
if not expected_ver or expected_ver < 0 or expected_ver % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local attempt_id = ARGV[8] or ''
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
  'learn_err_streak', ARGV[2],
  'err_streak', ARGV[2],
  'learn_latency_micro', ARGV[3],
  'learn_latency_peak_micro', ARGV[4],
  'learn_cost_micro', ARGV[5],
  'learn_has_outcome', ARGV[6],
  'learn_last_outcome_ms', ARGV[7],
  'learn_last_outcome_attempt', attempt_id)

if ARGV[9] and ARGV[9] ~= '' and ARGV[10] and ARGV[10] ~= '' then
  redis.call('HSET', KEYS[1],
    'learn_cache_hit_ratio_micro', ARGV[9],
    'learn_has_cache_outcome', ARGV[10])
end

return 1
