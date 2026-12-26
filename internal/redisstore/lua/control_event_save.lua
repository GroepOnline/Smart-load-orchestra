-- control_event_save.lua — revision-checked CAS update for a KindEvent entity
-- that atomically maintains its same-slot type and job_id secondary indexes.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx
-- KEYS[3] = old {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
-- KEYS[4] = old {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- KEYS[5] = new {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
-- KEYS[6] = new {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- Returns next_rev or redis.error_reply.

if #KEYS ~= 6 or #ARGV ~= 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local if_match = tonumber(ARGV[3])
local payload = ARGV[4]
if not id or id == '' or not payload or payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local function has_prefix(key, prefix)
  return type(key) == 'string' and #key > #prefix and string.sub(key, 1, #prefix) == prefix
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id then
  return redis.error_reply('ERR_BAD_INPUT')
end

local type_prefix = base .. ':idx:type:'
local job_prefix = base .. ':idx:job:'
if not has_prefix(KEYS[3], type_prefix) or not has_prefix(KEYS[4], job_prefix)
    or not has_prefix(KEYS[5], type_prefix) or not has_prefix(KEYS[6], job_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HGET', KEYS[1], 'rev')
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

local type_noop = base .. ':idx:type:none'
local job_noop = base .. ':idx:job:none'
if KEYS[3] ~= type_noop and KEYS[3] ~= KEYS[5] then
  redis.call('ZREM', KEYS[3], id)
end
if KEYS[4] ~= job_noop and KEYS[4] ~= KEYS[6] then
  redis.call('ZREM', KEYS[4], id)
end
if KEYS[5] ~= type_noop then
  redis.call('ZADD', KEYS[5], 0, id)
end
if KEYS[6] ~= job_noop then
  redis.call('ZADD', KEYS[6], 0, id)
end
return next_rev
