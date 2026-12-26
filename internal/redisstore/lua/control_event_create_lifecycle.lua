-- control_event_create_lifecycle.lua — atomically create a KindEvent entity,
-- advance its persistent incarnation counter, index it canonically, and update
-- same-slot secondary indexes by type and job_id.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx
-- KEYS[3] = {tenant:ctl-event}:life:<id>
-- KEYS[4] = {tenant:ctl-event}:idx:type:<sha256> or {tenant:ctl-event}:idx:type:none
-- KEYS[5] = {tenant:ctl-event}:idx:job:<sha256> or {tenant:ctl-event}:idx:job:none
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- Returns 1 (initial revision) or redis.error_reply.

if #KEYS ~= 5 or #ARGV ~= 3 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local payload = ARGV[3]
if not id or id == '' or not payload or payload == '' then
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
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or KEYS[3] ~= base .. ':life:' .. id then
  return redis.error_reply('ERR_BAD_INPUT')
end

local type_prefix = base .. ':idx:type:'
local job_prefix = base .. ':idx:job:'
if not has_prefix(KEYS[4], type_prefix) or not has_prefix(KEYS[5], job_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local generation = redis.call('HINCRBY', KEYS[3], 'value', 1)
redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'generation', generation,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
if KEYS[4] ~= base .. ':idx:type:none' then
  redis.call('ZADD', KEYS[4], 0, id)
end
if KEYS[5] ~= base .. ':idx:job:none' then
  redis.call('ZADD', KEYS[5], 0, id)
end
return 1
