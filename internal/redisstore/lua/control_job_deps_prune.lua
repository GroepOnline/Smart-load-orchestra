-- control_job_deps_prune.lua — atomically prune a job from
-- {tenant:ctl-job}:idx:deps_waiting when forced or when the live job is missing
-- or no longer in the queued state.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:ent:<job_id>
-- KEYS[3] = {tenant:ctl-job}:idx:deps_waiting
-- ARGV[1] = job_id
-- ARGV[2] = force ('0' or '1')
-- Returns 1 when removed from idx:deps_waiting, 0 otherwise, or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
local force = ARGV[2]
if type(job_id) ~= 'string' or job_id == '' or (force ~= '0' and force ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':ent:' .. job_id or
  KEYS[3] ~= base .. ':idx:deps_waiting' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if force == '1' then
  return redis.call('ZREM', KEYS[3], job_id)
end

local raw = redis.call('HGET', KEYS[2], 'payload')
if raw == false then
  return redis.call('ZREM', KEYS[3], job_id)
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.state ~= 'queued' then
  return redis.call('ZREM', KEYS[3], job_id)
end
return 0
