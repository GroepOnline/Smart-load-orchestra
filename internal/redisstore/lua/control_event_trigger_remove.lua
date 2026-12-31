-- control_event_trigger_remove.lua — revision-checked delete for an
-- EventTrigger entity with atomic same-slot enabled secondary index cleanup.
--
-- Single slot: every key shares the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1] = {tenant:ctl-event-trigger}:ent:<id>
-- KEYS[2] = {tenant:ctl-event-trigger}:idx
-- KEYS[3] = {tenant:ctl-event-trigger}:idx:enabled:<sha256> (or :idx:enabled:none)
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
local enabled_prefix = (base or '') .. ':idx:enabled:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  not valid_sha256_or_none(KEYS[3], enabled_prefix) then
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
if KEYS[3] ~= enabled_prefix .. 'none' then
  redis.call('ZREM', KEYS[3], id)
end

return 1
