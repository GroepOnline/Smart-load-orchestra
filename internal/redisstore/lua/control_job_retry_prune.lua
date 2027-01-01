-- control_job_retry_prune.lua — atomically prune a job from
-- {tenant:ctl-job}:idx:retry only when the live job entity is missing or
-- not in the retry_wait state.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:ent:<job_id>
-- KEYS[3] = {tenant:ctl-job}:idx:retry
-- ARGV[1] = job_id
-- Returns 1 when removed from idx:retry, 0 otherwise, or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
if type(job_id) ~= 'string' or job_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':ent:' .. job_id or
  KEYS[3] ~= base .. ':idx:retry' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[2], 'payload')
if raw == false then
  return redis.call('ZREM', KEYS[3], job_id)
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.state ~= 'retry_wait' then
  return redis.call('ZREM', KEYS[3], job_id)
end
return 0
