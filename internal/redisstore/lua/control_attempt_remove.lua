-- control_attempt_remove.lua — revision-checked delete for an Attempt entity
-- with atomic same-slot job and active secondary index cleanup.
--
-- Single slot: every key shares the {tenant:ctl-attempt} hash tag.
-- KEYS[1] = {tenant:ctl-attempt}:ent:<id>
-- KEYS[2] = {tenant:ctl-attempt}:idx
-- KEYS[3] = {tenant:ctl-attempt}:idx:job:<jobID> (or :idx:job:none)
-- KEYS[4] = {tenant:ctl-attempt}:idx:active
-- KEYS[5] = {tenant:ctl-attempt}:rollup:cache_telemetry
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 5 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
local job_prefix = (base or '') .. ':idx:job:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  type(KEYS[3]) ~= 'string' or #KEYS[3] <= #job_prefix or string.sub(KEYS[3], 1, #job_prefix) ~= job_prefix or
  KEYS[4] ~= base .. ':idx:active' or
  KEYS[5] ~= base .. ':rollup:cache_telemetry' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local existing = redis.call('HMGET', KEYS[1], 'rev', 'payload')
local cur = existing[1]
local prev_payload = existing[2]
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[3] ~= job_prefix .. 'none' then
  redis.call('ZREM', KEYS[3], id)
end
redis.call('ZREM', KEYS[4], id)
apply_cache_telemetry_delta(5, prev_payload, '')
return 1
