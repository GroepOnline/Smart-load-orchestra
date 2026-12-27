-- control_approval_active_index_prune.lua — atomically prune stale Approval IDs
-- from one same-slot active secondary index, skipping any ID whose live entity
-- is currently an unconsumed pending or approved approval for (action, resource_id).
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-approval} hash tag.
-- KEYS[1]       = {tenant:ctl-approval}:idx:active:<sha256>
-- KEYS[2..N+1]  = {tenant:ctl-approval}:ent:<id_i>
-- ARGV[1]       = action
-- ARGV[2]       = resource_id
-- ARGV[3..N+2]  = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 1 or #ARGV ~= #KEYS + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local action = ARGV[1]
local resource_id = ARGV[2]
if type(action) ~= 'string' or action == '' or type(resource_id) ~= 'string' or resource_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local idx_marker = ':idx:active:'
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
      decoded.action == action and decoded.resource_id == resource_id and
      (decoded.status == 'pending' or decoded.status == 'approved') and
      (decoded.consumption == nil or decoded.consumption == cjson.null) then
      still_member = true
    end
  end
  if not still_member then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
