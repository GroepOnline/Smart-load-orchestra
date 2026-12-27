-- control_tenant_quota_index_prune.lua — atomically prune stale TenantQuota IDs
-- from one same-slot tenant secondary index, skipping any ID whose live entity
-- currently belongs to the requested tenant.
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-tenant-quota}
-- hash tag.
-- KEYS[1]       = {tenant:ctl-tenant-quota}:idx:tenant:<sha256>
-- KEYS[2..N+1]  = {tenant:ctl-tenant-quota}:ent:<id_i>
-- ARGV[1]       = tenant_id
-- ARGV[2..N+1]  = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 1 or #KEYS ~= #ARGV then
  return redis.error_reply('ERR_BAD_INPUT')
end

local tenant_id = ARGV[1]
if type(tenant_id) ~= 'string' or tenant_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local idx_marker = ':idx:tenant:'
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
  local id = ARGV[i]
  if type(id) ~= 'string' or id == '' or KEYS[i] ~= base .. ':ent:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local pruned = 0
for i = 2, #KEYS do
  local id = ARGV[i]
  local raw = redis.call('HGET', KEYS[i], 'payload')
  local still_member = false
  if raw ~= false and raw ~= '' then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' and decoded.id == id and decoded.tenant_id == tenant_id then
      still_member = true
    end
  end
  if not still_member then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
