-- control_tenant_quota_index_sync.lua — atomically move a TenantQuota between
-- its same-slot tenant secondary indexes, or add/remove a single side.
--
-- Single slot: KEYS[1] and KEYS[2] share the {tenant:...} hash tag of the
-- tenant quota slot family.
-- KEYS[1] = previous tenant index key, or '<base>:idx:tenant:none' when the
--           quota had no previous tenant index entry
-- KEYS[2] = next tenant index key, or '<base>:idx:tenant:none' when the
--           quota has no next tenant index entry
-- ARGV[1] = quota id
-- Returns 1 on success.

if #KEYS ~= 2 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local idx_marker = ':idx:tenant:'
if type(id) ~= 'string' or id == '' or id:find(idx_marker, 1, true) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function split_index_key(key)
  local idx = string.find(key, idx_marker, 1, true)
  if not idx or idx <= 1 then
    return nil, nil
  end
  local base = string.sub(key, 1, idx - 1)
  local suffix = string.sub(key, idx + #idx_marker)
  if not base:match('^%{[^{}]+%}$') then
    return nil, nil
  end
  if suffix ~= 'none' and not (#suffix == 64 and suffix:match('^[0-9a-f]+$')) then
    return nil, nil
  end
  return base, suffix
end

local base1, suffix1 = split_index_key(KEYS[1])
local base2, suffix2 = split_index_key(KEYS[2])
if not base1 or not base2 or base1 ~= base2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local none_key = base1 .. idx_marker .. 'none'

-- Remove from the previous index when it differs from the next one.
if KEYS[1] ~= none_key and KEYS[1] ~= KEYS[2] then
  redis.call('ZREM', KEYS[1], id)
end
if KEYS[2] ~= none_key then
  redis.call('ZADD', KEYS[2], 0, id)
end
return 1
