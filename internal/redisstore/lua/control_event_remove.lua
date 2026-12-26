-- control_event_remove.lua — revision-checked delete for a KindEvent entity
-- that atomically removes its same-slot type and job_id secondary index entries.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx
-- KEYS[3] = old {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
-- KEYS[4] = old {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 4 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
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
if not has_prefix(KEYS[3], type_prefix) or not has_prefix(KEYS[4], job_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[3] ~= base .. ':idx:type:none' then
  redis.call('ZREM', KEYS[3], id)
end
if KEYS[4] ~= base .. ':idx:job:none' then
  redis.call('ZREM', KEYS[4], id)
end
return 1
