-- control_pool_index_prune.lua — atomically prune stale System or Rule IDs
-- from one same-slot pool secondary index, skipping any ID whose live entity
-- currently belongs to the requested pool.
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-system} or
-- {tenant:ctl-rule} hash tag.
-- KEYS[1]       = {tenant:ctl-<kind>}:idx:pool:<pool_id>
-- KEYS[2..N+1]  = {tenant:ctl-<kind>}:ent:<id_i>
-- ARGV[1]       = pool_id
-- ARGV[2..N+1]  = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 2 or #KEYS ~= #ARGV then
  return redis.error_reply('ERR_BAD_INPUT')
end

local pool_id = ARGV[1]
if type(pool_id) ~= 'string' or pool_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[1], ':idx:pool:' .. pool_id)
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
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
    if ok and type(decoded) == 'table' and decoded.id == id and decoded.pool_id == pool_id then
      still_member = true
    end
  end
  if not still_member then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
