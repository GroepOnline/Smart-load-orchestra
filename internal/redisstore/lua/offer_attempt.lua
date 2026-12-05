-- offer_attempt.lua — atomically create an offered attempt on an online system.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:sys:<sid>  hash: status
-- KEYS[2] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, job, ...
-- ARGV[1] = now_ms         caller-supplied deterministic clock (no Lua TIME)
-- ARGV[2] = sys_id         selected system
-- ARGV[3] = attempt_id     new attempt id
-- ARGV[4] = job_id         owning job id
-- ARGV[5] = handoff_mode   attempt handoff mode
-- ARGV[6] = isolation      isolation class
-- ARGV[7] = estimated_units positive integer estimate
-- Returns now_ms or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local sys_id = ARGV[2]
local aid = ARGV[3]
local job_id = ARGV[4]
local kind = ARGV[5]
local isolation = ARGV[6]
local estimated = tonumber(ARGV[7])
if not estimated or estimated < 1 or estimated % 1 ~= 0 or estimated > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':sys:' .. sys_id)
if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or job_id == '' or kind == '' or isolation == ''
  or KEYS[2] ~= base .. ':att:' .. aid then
  return redis.error_reply('ERR_BAD_INPUT')
end

local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'online' then
  return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
end
if redis.call('HGET', KEYS[2], 'state') ~= false then
  return redis.error_reply('ERR_ATTEMPT_EXISTS')
end

redis.call('HSET', KEYS[2],
  'state', 'offered',
  'kind', kind,
  'sys', sys_id,
  'job', job_id,
  'isolation', isolation,
  'estimated_units', estimated,
  'revision', 0,
  'created_ms', now_ms,
  'updated_ms', now_ms)
return now_ms
