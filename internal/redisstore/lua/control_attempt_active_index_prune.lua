-- control_attempt_active_index_prune.lua — atomically prune stale Attempt IDs
-- from the same-slot active secondary index, skipping any ID whose live entity
-- is currently in an active state (offered, claimed, running, reconciling).
--
-- Single slot: KEYS[1] and KEYS[2..N+1] share the {tenant:ctl-attempt} hash tag.
-- KEYS[1]       = {tenant:ctl-attempt}:idx:active
-- KEYS[2..N+1]  = {tenant:ctl-attempt}:ent:<id_i>
-- ARGV[1..N]    = id_i
-- Returns the number of members removed from KEYS[1].

if #KEYS < 1 or #ARGV ~= #KEYS - 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx:active')
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

if #KEYS == 1 then
  return 0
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
  local still_active = false
  if raw ~= false and raw ~= '' then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' and decoded.id == id and
      (decoded.state == 'offered' or decoded.state == 'claimed' or
       decoded.state == 'running' or decoded.state == 'reconciling') then
      still_active = true
    end
  end
  if not still_active then
    pruned = pruned + redis.call('ZREM', KEYS[1], id)
  end
end

return pruned
