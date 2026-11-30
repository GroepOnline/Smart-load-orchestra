-- control_entity_create.lua — atomically create a control-plane entity and index it.
--
-- Single slot: KEYS[1] and KEYS[2] share the same {tenant:ctl-...} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:ent:<id>
-- KEYS[2] = {tenant:ctl-<kind>}:idx
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- Returns 1 (initial revision) or redis.error_reply.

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

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id then
  return redis.error_reply('ERR_BAD_INPUT')
end
if KEYS[3] and KEYS[3] ~= base .. ':life:' .. id then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
if KEYS[3] then
  local generation = redis.call('HINCRBY', KEYS[3], 'value', 1)
  redis.call('HSET', KEYS[1], 'generation', generation)
end
redis.call('ZADD', KEYS[2], 0, id)
return 1
