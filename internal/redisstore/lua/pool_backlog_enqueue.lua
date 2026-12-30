-- pool_backlog_enqueue.lua — atomically enqueue a capacity-blocked job into
-- a pool's same-slot priority backlog.
--
-- KEYS[1] = {pool:<pid>}:backlog              zset: job_id -> sort score
-- KEYS[2] = {pool:<pid>}:backlog:enqueued     hash: job_id -> enqueued_ms
-- KEYS[3] = {pool:<pid>}:backlog:tenants      hash: tenant_id -> queued count
-- KEYS[4] = {pool:<pid>}:backlog:tenant:<tid> zset: job_id -> sort score
-- KEYS[5] = {pool:<pid>}:backlog:preempt      hash: per-job/attempt preemption metadata
-- ARGV[1] = now_ms
-- ARGV[2] = job_id
-- ARGV[3] = tenant_id
-- ARGV[4] = score (integer sort score; smaller sorts first)
-- ARGV[5] = front_of_tier ('0' or '1')
-- Returns 1 if newly enqueued, 0 if already present and updated.

if #KEYS ~= 5 or #ARGV ~= 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local job_id = ARGV[2]
local tenant_id = ARGV[3]
local score = tonumber(ARGV[4])
local front = ARGV[5]
if job_id == '' or tenant_id == '' or not score or math.abs(score) > 9007199254740991 or score % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
if front ~= '0' and front ~= '1' then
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

local existing = redis.call('HGET', KEYS[2], job_id)
redis.call('ZADD', KEYS[1], score, job_id)
redis.call('ZADD', KEYS[4], score, job_id)
if front == '1' then
  redis.call('HSET', KEYS[5], 'front:' .. job_id, '1')
end
if existing ~= false then
  return 0
end

redis.call('HSET', KEYS[2], job_id, string.format('%.0f', now_ms))
redis.call('HINCRBY', KEYS[3], tenant_id, 1)
return 1
