-- append_attempt_logs.lua — atomically validate a live lease and append logs.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. The lease/fence
-- validation and the monotonic log-field write are indivisible, so a reaper
-- cannot advance the fence between validation and append.
-- KEYS[1] = {pool:<pid>}:sys:<sid>       hash: status (shape/ownership check)
-- KEYS[2] = {pool:<pid>}:att:<aid>       hash: state, sys, fence, lease_exp, log_max_offset
-- KEYS[3] = {pool:<pid>}:att:<aid>:logs  hash: offset -> message
-- ARGV[1] = now_ms
-- ARGV[2] = fence
-- ARGV[3] = sys_id
-- ARGV[4] = attempt_id
-- ARGV[5] = offset
-- ARGV[6] = message_count
-- ARGV[7] = max_total_lines
-- ARGV[8] = log_ttl_ms
-- ARGV[9..] = messages
-- Returns message_count or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local fence = ARGV[2]
local sys_id = ARGV[3]
local aid = ARGV[4]
local offset = tonumber(ARGV[5])
local count = tonumber(ARGV[6])
local max_total = tonumber(ARGV[7])
local ttl_ms = tonumber(ARGV[8])
if not max_total or max_total < 1 or max_total % 1 ~= 0 or not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not offset or offset < 0 or offset % 1 ~= 0 or not count or count < 1 or count % 1 ~= 0 or #ARGV < 8 + count then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[2], ':att:' .. aid)
if not base or not base:match('^%{[^{}]+%}$') or sys_id == '' or aid == ''
  or KEYS[1] ~= base .. ':sys:' .. sys_id or KEYS[3] ~= KEYS[2] .. ':logs' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local att = redis.call('HMGET', KEYS[2], 'state', 'sys', 'fence', 'lease_exp', 'log_max_offset')
local state = att[1]
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
if not att[3] or att[3] ~= fence then
  return redis.error_reply('ERR_FENCE_MISMATCH')
end
if att[2] ~= sys_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end
if state ~= 'claimed' and state ~= 'running' then
  return redis.error_reply('ERR_ATTEMPT_STATE')
end
local lease_exp = tonumber(att[4])
if not lease_exp or now_ms >= lease_exp then
  return redis.error_reply('ERR_NO_LEASE')
end

local new_fields = 0
for i = 1, count do
  if redis.call('HEXISTS', KEYS[3], tostring(offset + i - 1)) == 0 then
    new_fields = new_fields + 1
  end
end
local existing = redis.call('HLEN', KEYS[3])
if existing + new_fields > max_total then
  return redis.error_reply('ERR_LOG_LIMIT')
end

for i = 1, count do
  redis.call('HSET', KEYS[3], tostring(offset + i - 1), ARGV[8 + i])
end
local max_off = offset + count - 1
local prev_max = tonumber(att[5])
if not prev_max or max_off > prev_max then
  redis.call('HSET', KEYS[2], 'log_max_offset', tostring(max_off))
end
redis.call('PEXPIRE', KEYS[3], ttl_ms)
return count
