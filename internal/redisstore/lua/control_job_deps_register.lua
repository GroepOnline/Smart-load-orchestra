-- control_job_deps_register.lua — atomically register a job's upstream
-- dependency reverse-index edges and enqueue the job in idx:deps_waiting when
-- the job is still queued.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:ent:<job_id>
-- KEYS[3] = {tenant:ctl-job}:idx:deps_waiting
-- KEYS[4..3+N] = {tenant:ctl-job}:dep:down:<upstream_job_id>
-- ARGV[1] = job_id
-- Returns 1 when added to idx:deps_waiting, 0 otherwise, or redis.error_reply.

if #KEYS < 4 or #KEYS > 35 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
if type(job_id) ~= 'string' or job_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
local down_prefix = base and (base .. ':dep:down:') or ''
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':ent:' .. job_id or
  KEYS[3] ~= base .. ':idx:deps_waiting' then
  return redis.error_reply('ERR_BAD_INPUT')
end
for i = 4, #KEYS do
  if string.sub(KEYS[i], 1, #down_prefix) ~= down_prefix or #KEYS[i] <= #down_prefix then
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

for i = 4, #KEYS do
  redis.call('ZADD', KEYS[i], 0, job_id)
end
if decoded.state == 'queued' then
  redis.call('ZADD', KEYS[3], 0, job_id)
  return 1
end
return 0
