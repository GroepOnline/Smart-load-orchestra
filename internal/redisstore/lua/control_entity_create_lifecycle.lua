-- control_entity_create_lifecycle.lua — atomically create a control-plane entity, index it, and advance its persistent incarnation counter.
--
-- Single slot: KEYS[1] and KEYS[2] share the same {tenant:ctl-...} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:ent:<id>
-- KEYS[2] = {tenant:ctl-<kind>}:idx
-- KEYS[3] = {tenant:ctl-<kind>}:life:<id>
-- KEYS[4] = (optional) {tenant:ctl-attempt}:idx:job:<jobID> or {tenant:ctl-decision-trace}:idx:created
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

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or KEYS[3] ~= base .. ':life:' .. id then
  return redis.error_reply('ERR_BAD_INPUT')
end
local created_idx = false
if #KEYS >= 4 then
  if KEYS[4] == base .. ':idx:created' then
    created_idx = true
  else
    local prefix = base .. ':idx:job:'
    if type(KEYS[4]) ~= 'string' or #KEYS[4] <= #prefix or string.sub(KEYS[4], 1, #prefix) ~= prefix then
      return redis.error_reply('ERR_BAD_INPUT')
    end
  end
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
if #KEYS >= 4 then
  if created_idx then
    redis.call('ZADD', KEYS[4], now_ms, id)
  else
    redis.call('ZADD', KEYS[4], 0, id)
  end
end
return 1
