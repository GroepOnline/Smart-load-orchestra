-- control_event_trigger_enabled_index_prune.lua — atomically prune stale
-- EventTrigger IDs from one same-slot enabled secondary index, skipping any ID
-- whose live entity is currently enabled for (event_source, tenant_id).
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1]       = {tenant:ctl-event-trigger}:idx:enabled:<sha256>
-- KEYS[2..N+1]  = {tenant:ctl-event-trigger}:ent:<id_i>
-- ARGV[1]       = event_source
-- ARGV[2]       = tenant_id
-- ARGV[3..N+2]  = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 1 or #ARGV ~= #KEYS + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local event_source = ARGV[1]
local tenant_id = ARGV[2]
if type(event_source) ~= 'string' or event_source == '' or type(tenant_id) ~= 'string' or tenant_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local idx_marker = ':idx:enabled:'
local idx_pos = string.find(KEYS[1], idx_marker, 1, true)
if not idx_pos then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = string.sub(KEYS[1], 1, idx_pos - 1)
local digest = string.sub(KEYS[1], idx_pos + #idx_marker)
if not base:match('^%{[^{}]+%}$') or #digest ~= 64 or not digest:match('^[0-9a-f]+$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

if #KEYS == 1 then
  return 0
end

for i = 2, #KEYS do
  local id = ARGV[i + 1]
  if type(id) ~= 'string' or id == '' or KEYS[i] ~= base .. ':ent:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local pruned = 0
for i = 2, #KEYS do
  local id = ARGV[i + 1]
  local raw = redis.call('HGET', KEYS[i], 'payload')
  local still_member = false
  if raw ~= false and raw ~= '' then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' and decoded.id == id and
      decoded.enabled == true and
      decoded.event_source == event_source and
      decoded.tenant_id == tenant_id then
      still_member = true
    end
  end
  if not still_member then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
