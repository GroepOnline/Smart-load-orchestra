-- control_event_filter_index_prune.lua — atomically prune stale Event IDs
-- from one same-slot type or job_id secondary index, skipping any ID whose
-- live entity currently matches the index filter.
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-event} hash tag.
-- KEYS[1]       = {tenant:ctl-event}:idx:type:<sha256> or {tenant:ctl-event}:idx:job:<sha256>
-- KEYS[2..N+1]  = {tenant:ctl-event}:ent:<id_i>
-- ARGV[1]       = filter_kind ("type" or "job_id")
-- ARGV[2]       = filter_value
-- ARGV[3..N+2]  = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 1 or #ARGV ~= #KEYS + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local filter_kind = ARGV[1]
local filter_value = ARGV[2]
if type(filter_kind) ~= 'string' or type(filter_value) ~= 'string' or filter_value == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local idx_marker
if filter_kind == 'type' then
  idx_marker = ':idx:type:'
elseif filter_kind == 'job_id' then
  idx_marker = ':idx:job:'
else
  return redis.error_reply('ERR_BAD_INPUT')
end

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
    if ok and type(decoded) == 'table' and decoded.id == id then
      if filter_kind == 'type' then
        still_member = decoded.type == filter_value
      elseif type(decoded.data) == 'table' then
        still_member = decoded.data.job_id == filter_value
      end
    end
  end
  if not still_member then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
