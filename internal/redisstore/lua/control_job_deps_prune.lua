-- control_job_deps_prune.lua — atomically prune a job from
-- {tenant:ctl-job}:idx:deps_waiting when forced or when the live job is missing
-- or no longer in the queued state.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:ent:<job_id>
-- KEYS[3] = {tenant:ctl-job}:idx:deps_waiting
-- KEYS[4..3+N] = optional {tenant:ctl-job}:dep:down:<upstream_job_id>
-- ARGV[1] = job_id
-- ARGV[2] = force ('0' or '1')
-- Returns 1 when removed from idx:deps_waiting, 0 otherwise, or redis.error_reply.

if #KEYS < 3 or #KEYS > 35 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
local force = ARGV[2]
if type(job_id) ~= 'string' or job_id == '' or (force ~= '0' and force ~= '1') then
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

local function prune_all()
  for i = 4, #KEYS do
    redis.call('ZREM', KEYS[i], job_id)
  end
  return redis.call('ZREM', KEYS[3], job_id)
end

if force == '1' then
  return prune_all()
end

local raw = redis.call('HGET', KEYS[2], 'payload')
if raw == false then
  return prune_all()
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.state ~= 'queued' then
  return prune_all()
end
return 0
