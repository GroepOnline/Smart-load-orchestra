-- control_event_trigger_save.lua — revision-checked CAS update for an
-- EventTrigger entity with atomic same-slot enabled secondary index maintenance.
--
-- Single slot: every key shares the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1] = {tenant:ctl-event-trigger}:ent:<id>
-- KEYS[2] = {tenant:ctl-event-trigger}:idx
-- KEYS[3] = {tenant:ctl-event-trigger}:idx:enabled:<old_sha256> (or :idx:enabled:none)
-- KEYS[4] = {tenant:ctl-event-trigger}:idx:enabled:<new_sha256> (or :idx:enabled:none)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- ARGV[5] = is_enabled ('0' or '1')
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
local is_enabled = ARGV[5]
if not id or id == '' or not payload or payload == '' or
  (is_enabled ~= '0' and is_enabled ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
local enabled_prefix = (base or '') .. ':idx:enabled:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  not valid_sha256_or_none(KEYS[3], enabled_prefix) or
  not valid_sha256_or_none(KEYS[4], enabled_prefix) then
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

local enabled_none = enabled_prefix .. 'none'
if KEYS[3] ~= enabled_none and KEYS[3] ~= KEYS[4] then
  redis.call('ZREM', KEYS[3], id)
end
if KEYS[4] ~= enabled_none then
  if is_enabled == '1' then
    redis.call('ZADD', KEYS[4], 0, id)
  else
    redis.call('ZREM', KEYS[4], id)
  end
end

return next_rev
