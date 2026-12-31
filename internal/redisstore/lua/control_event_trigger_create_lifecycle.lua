-- control_event_trigger_create_lifecycle.lua — atomically create an EventTrigger
-- entity, advance its persistent incarnation counter, and update its same-slot
-- enabled secondary index.
--
-- Single slot: every key shares the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1] = {tenant:ctl-event-trigger}:ent:<id>
-- KEYS[2] = {tenant:ctl-event-trigger}:idx
-- KEYS[3] = {tenant:ctl-event-trigger}:life:<id>
-- KEYS[4] = {tenant:ctl-event-trigger}:idx:enabled:<sha256> (or :idx:enabled:none)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = is_enabled ('0' or '1')
-- Returns 1 (initial revision) or redis.error_reply.

if #KEYS ~= 4 or #ARGV ~= 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local payload = ARGV[3]
local is_enabled = ARGV[4]
if not id or id == '' or not payload or payload == '' or
  (is_enabled ~= '0' and is_enabled ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':life:' .. id or
  not valid_sha256_or_none(KEYS[4], base .. ':idx:enabled:') then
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

if is_enabled == '1' and KEYS[4] ~= base .. ':idx:enabled:none' then
  redis.call('ZADD', KEYS[4], 0, id)
end

return 1
