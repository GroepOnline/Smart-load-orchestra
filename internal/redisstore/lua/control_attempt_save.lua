-- control_attempt_save.lua — revision-checked CAS update for an Attempt entity
-- with atomic same-slot active secondary index maintenance.
--
-- Single slot: every key shares the {tenant:ctl-attempt} hash tag.
-- KEYS[1] = {tenant:ctl-attempt}:ent:<id>
-- KEYS[2] = {tenant:ctl-attempt}:idx
-- KEYS[3] = {tenant:ctl-attempt}:idx:active
-- KEYS[4] = {tenant:ctl-attempt}:rollup:cache_telemetry
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- ARGV[5] = is_active ('0' or '1')
-- Returns next_rev or redis.error_reply.

if #KEYS ~= 4 or #ARGV ~= 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local if_match = tonumber(ARGV[3])
local payload = ARGV[4]
local is_active = ARGV[5]
if not id or id == '' or not payload or payload == '' or
  (is_active ~= '0' and is_active ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':idx:active' or
  KEYS[4] ~= base .. ':rollup:cache_telemetry' then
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

local next_rev = if_match + 1
redis.call('HSET', KEYS[1],
  'rev', next_rev,
  'payload', payload,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
if is_active == '1' then
  redis.call('ZADD', KEYS[3], 0, id)
else
  redis.call('ZREM', KEYS[3], id)
end
apply_cache_telemetry_delta(4, prev_payload, payload)
return next_rev
