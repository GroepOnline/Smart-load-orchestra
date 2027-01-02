-- control_attempt_create_lifecycle.lua — atomically create an Attempt entity,
-- advance its persistent incarnation counter, and update its same-slot job and
-- active secondary indexes.
--
-- Single slot: every key shares the {tenant:ctl-attempt} hash tag.
-- KEYS[1] = {tenant:ctl-attempt}:ent:<id>
-- KEYS[2] = {tenant:ctl-attempt}:idx
-- KEYS[3] = {tenant:ctl-attempt}:life:<id>
-- KEYS[4] = {tenant:ctl-attempt}:idx:job:<jobID> (or :idx:job:none)
-- KEYS[5] = {tenant:ctl-attempt}:idx:active
-- KEYS[6] = {tenant:ctl-attempt}:rollup:cache_telemetry
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = is_active ('0' or '1')
-- Returns 1 (initial revision) or redis.error_reply.

if #KEYS ~= 6 or #ARGV ~= 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local payload = ARGV[3]
local is_active = ARGV[4]
if not id or id == '' or not payload or payload == '' or
  (is_active ~= '0' and is_active ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
local job_prefix = (base or '') .. ':idx:job:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':life:' .. id or
  type(KEYS[4]) ~= 'string' or #KEYS[4] <= #job_prefix or string.sub(KEYS[4], 1, #job_prefix) ~= job_prefix or
  KEYS[5] ~= base .. ':idx:active' or
  KEYS[6] ~= base .. ':rollup:cache_telemetry' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local generation = redis.call('HINCRBY', KEYS[3], 'value', 1)
redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'generation', generation,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
if KEYS[4] ~= job_prefix .. 'none' then
  redis.call('ZADD', KEYS[4], 0, id)
end
if is_active == '1' then
  redis.call('ZADD', KEYS[5], 0, id)
end
apply_cache_telemetry_delta(6, '', payload)
return 1
