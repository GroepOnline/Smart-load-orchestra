-- pool_backlog_remove.lua — atomically remove a job from a pool's same-slot
-- priority backlog and update tenant counters.
--
-- KEYS[1] = {pool:<pid>}:backlog              zset: job_id -> sort score
-- KEYS[2] = {pool:<pid>}:backlog:enqueued     hash: job_id -> enqueued_ms
-- KEYS[3] = {pool:<pid>}:backlog:tenants      hash: tenant_id -> queued count
-- KEYS[4] = {pool:<pid>}:backlog:tenant:<tid> zset: job_id -> sort score
-- KEYS[5] = {pool:<pid>}:backlog:preempt      hash: per-job/attempt preemption metadata
-- ARGV[1] = job_id
-- ARGV[2] = tenant_id
-- Returns 1 if removed, 0 if not present.

if #KEYS ~= 5 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[1]
local tenant_id = ARGV[2]
if job_id == '' or tenant_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':backlog')
if not base or not base:match('^%{[^{}]+%}$')
  or KEYS[2] ~= base .. ':backlog:enqueued'
  or KEYS[3] ~= base .. ':backlog:tenants'
  or KEYS[4] ~= base .. ':backlog:tenant:' .. tenant_id
  or KEYS[5] ~= base .. ':backlog:preempt' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local had_enq = redis.call('HDEL', KEYS[2], job_id)
local had_z = redis.call('ZREM', KEYS[1], job_id)
redis.call('ZREM', KEYS[4], job_id)
redis.call('HDEL', KEYS[5], 'front:' .. job_id)

if had_enq == 0 and had_z == 0 then
  return 0
end

local remaining = tonumber(redis.call('HINCRBY', KEYS[3], tenant_id, -1)) or 0
if remaining <= 0 then
  redis.call('HDEL', KEYS[3], tenant_id)
end
return 1
