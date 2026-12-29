-- control_decision_status_index_backfill_batch.lua — atomically read live
-- decision entity statuses and update their same-slot status secondary indexes
-- in one batch.
--
-- Single slot: every key shares the {tenant:ctl-<kind>} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:idx:status:pending
-- KEYS[2] = {tenant:ctl-<kind>}:idx:status:approved
-- KEYS[3] = {tenant:ctl-<kind>}:idx:status:rejected
-- KEYS[4..N] = {tenant:ctl-<kind>}:ent:<id_i>
-- ARGV[1..M] = <id_i> (M >= 1, N == M + 3)
-- Returns the number of live entities indexed in this batch or redis.error_reply.

if #ARGV < 1 or #KEYS ~= (#ARGV + 3) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx:status:pending')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':idx:status:approved' or
  KEYS[3] ~= base .. ':idx:status:rejected' then
  return redis.error_reply('ERR_BAD_INPUT')
end

for i = 1, #ARGV do
  local id = ARGV[i]
  if type(id) ~= 'string' or id == '' or KEYS[i + 3] ~= base .. ':ent:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local statuses = {}
for i = 1, #ARGV do
  local id = ARGV[i]
  local raw = redis.call('HGET', KEYS[i + 3], 'payload')
  if raw == false or raw == '' then
    statuses[i] = ''
  else
    local ok, decoded = pcall(cjson.decode, raw)
    if not ok or type(decoded) ~= 'table' or decoded.id ~= id then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    local status = decoded.status
    if status ~= 'pending' and status ~= 'approved' and status ~= 'rejected' then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    statuses[i] = status
  end
end

local indexed = 0
for i = 1, #ARGV do
  local id = ARGV[i]
  local status = statuses[i]
  if status == '' then
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
    redis.call('ZREM', KEYS[3], id)
  elseif status == 'pending' then
    redis.call('ZADD', KEYS[1], 0, id)
    redis.call('ZREM', KEYS[2], id)
    redis.call('ZREM', KEYS[3], id)
    indexed = indexed + 1
  elseif status == 'approved' then
    redis.call('ZADD', KEYS[2], 0, id)
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZREM', KEYS[3], id)
    indexed = indexed + 1
  else
    redis.call('ZADD', KEYS[3], 0, id)
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
    indexed = indexed + 1
  end
end

return indexed
