-- control_system_draining_index_prune.lua — atomically prune stale System IDs
-- from {tenant:ctl-system}:idx:draining unless the live entity is still in
-- status 'draining' with a non-empty drain_deadline_at.
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-system} hash tag.
-- KEYS[1]       = {tenant:ctl-system}:idx:draining
-- KEYS[2..N+1]  = {tenant:ctl-system}:ent:<id_i>
-- ARGV[1..N]    = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 2 or #ARGV ~= #KEYS - 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx:draining')
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

for i = 2, #KEYS do
  local id = ARGV[i - 1]
  if type(id) ~= 'string' or id == '' or KEYS[i] ~= base .. ':ent:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local pruned = 0
for i = 2, #KEYS do
  local id = ARGV[i - 1]
  local raw = redis.call('HGET', KEYS[i], 'payload')
  local still_draining = false
  if raw ~= false and raw ~= '' then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' and decoded.id == id and decoded.status == 'draining'
      and type(decoded.drain_deadline_at) == 'string' and decoded.drain_deadline_at ~= '' then
      still_draining = true
    end
  end
  if not still_draining then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
