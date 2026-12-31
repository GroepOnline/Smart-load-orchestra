-- control_event_trigger_index_backfill_entry.lua — atomically recheck an
-- EventTrigger entity's live enabled/event_source/tenant_id before backfilling
-- its same-slot enabled secondary index.
--
-- Single slot: KEYS[1] and KEYS[2] share the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1] = {tenant:ctl-event-trigger}:ent:<id>
-- KEYS[2] = {tenant:ctl-event-trigger}:idx:enabled:<sha256>
-- ARGV[1] = id
-- ARGV[2] = expected_event_source
-- ARGV[3] = expected_tenant_id
-- Returns:
--   0 = entity concurrently deleted or disabled (not indexed, do not retry)
--   1 = indexed into KEYS[2]
--   2 = entity event_source or tenant_id changed concurrently (caller should reload and retry)
--   3 = entity payload malformed or missing id/event_source/tenant_id (skipped, do not retry)

if #KEYS ~= 2 or #ARGV ~= 3 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local expected_source = ARGV[2]
local expected_tenant = ARGV[3]
if type(id) ~= 'string' or id == '' or
  type(expected_source) ~= 'string' or expected_source == '' or
  type(expected_tenant) ~= 'string' or expected_tenant == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':ent:' .. id)
local idx_prefix = base and (base .. ':idx:enabled:') or ''
local digest = (base and string.sub(KEYS[2], 1, #idx_prefix) == idx_prefix) and string.sub(KEYS[2], #idx_prefix + 1) or ''
if not base or not base:match('^%{[^{}]+%}$') or #digest ~= 64 or not digest:match('^[0-9a-f]+$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return 0
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= id or
  type(decoded.event_source) ~= 'string' or decoded.event_source == '' or
  type(decoded.tenant_id) ~= 'string' or decoded.tenant_id == '' then
  return 3
end

if decoded.enabled ~= true then
  return 0
end

if decoded.event_source ~= expected_source or decoded.tenant_id ~= expected_tenant then
  return 2
end

redis.call('ZADD', KEYS[2], 0, id)
return 1
