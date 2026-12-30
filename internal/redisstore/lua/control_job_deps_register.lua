-- control_job_deps_register.lua — atomically register a job's upstream
-- dependency reverse-index edges and enqueue the job in idx:deps_waiting when
-- the job is still queued.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:ent:<job_id>
-- KEYS[3] = {tenant:ctl-job}:idx:deps_waiting
-- KEYS[4..3+N] = {tenant:ctl-job}:dep:down:<upstream_job_id>
-- KEYS[4+N..3+2*N] = {tenant:ctl-job}:dep:lineage:<upstream_job_id>
-- ARGV[1] = job_id
-- Returns 1 when added to idx:deps_waiting, 0 otherwise, or redis.error_reply.

if #KEYS < 5 or #KEYS > 67 or (#KEYS - 3) % 2 ~= 0 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
if type(job_id) ~= 'string' or job_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
local down_prefix = base and (base .. ':dep:down:') or ''
local lineage_prefix = base and (base .. ':dep:lineage:') or ''
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':ent:' .. job_id or
  KEYS[3] ~= base .. ':idx:deps_waiting' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local dep_count = (#KEYS - 3) / 2
for i = 1, dep_count do
  local down_key = KEYS[3 + i]
  local lineage_key = KEYS[3 + dep_count + i]
  if string.sub(down_key, 1, #down_prefix) ~= down_prefix or #down_key <= #down_prefix then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  local up_id = string.sub(down_key, #down_prefix + 1)
  if lineage_key ~= lineage_prefix .. up_id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local raw = redis.call('HGET', KEYS[2], 'payload')
if raw == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if decoded.state ~= 'queued' then
  return 0
end
for i = 4, #KEYS do
  redis.call('ZADD', KEYS[i], 0, job_id)
end
redis.call('ZADD', KEYS[3], 0, job_id)
return 1
