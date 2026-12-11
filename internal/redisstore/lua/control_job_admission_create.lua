-- control_job_admission_create.lua — atomically admit and create a Job entity.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag. Job entities
-- already live in this slot, so quota counters can move in the same Lua
-- transition without scanning or crossing slots.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:life:<id>
-- KEYS[6] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = tenant_id
-- ARGV[5] = admission class: queued|active
-- ARGV[6] = max queued (0 = unlimited)
-- ARGV[7] = max active (0 = unlimited)
-- ARGV[8] = queued superseded by this admission
-- ARGV[9] = concurrency guard enabled: 1 or empty
-- Returns 1 (initial revision) or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local id = ARGV[2]
local payload = ARGV[3]
local tenant = ARGV[4]
local class = ARGV[5]
local max_queued = tonumber(ARGV[6])
local max_active = tonumber(ARGV[7])
local superseded = tonumber(ARGV[8])
local concurrency_enabled = ARGV[9]
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not id or id == '' or not payload or payload == '' or not tenant or tenant == '' or
  (class ~= 'queued' and class ~= 'active') or
  not max_queued or max_queued < 0 or max_queued % 1 ~= 0 or
  not max_active or max_active < 0 or max_active % 1 ~= 0 or
  not superseded or superseded < 0 or superseded % 1 ~= 0 or
  (concurrency_enabled ~= '' and concurrency_enabled ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or KEYS[5] ~= base .. ':life:' .. id or
  (concurrency_enabled == '' and KEYS[6] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[6] == base .. ':conc:none' or string.sub(KEYS[6], 1, #(base .. ':conc:')) ~= base .. ':conc:')) then
  return redis.error_reply('ERR_BAD_INPUT')
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local tenant_key = cjson.encode(tenant)
local member_key = tenant_key .. ':' .. id
local queued = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':queued')) or 0
local active = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':active')) or 0
local effective_queued = queued - superseded
if effective_queued < 0 then
  effective_queued = 0
end
if max_active > 0 and active >= max_active then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end
if class == 'queued' and max_queued > 0 and effective_queued + 1 > max_queued then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end

if concurrency_enabled == '1' then
  local holder = redis.call('HGET', KEYS[6], 'holder')
  if holder and holder ~= id then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
end

local generation = redis.call('HINCRBY', KEYS[5], 'value', 1)
redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'generation', generation,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
redis.call('HINCRBY', KEYS[3], tenant_key .. ':' .. class, 1)
redis.call('HSET', KEYS[4], member_key, class)
if concurrency_enabled == '1' then
  redis.call('HSET', KEYS[6], 'holder', id)
end
return 1
