-- control_pr_admission_barrier_acquire.lua — acquire or refresh one exact pull-request admission barrier.
--
-- Single slot: the only key is in {tenant:ctl-job}.
-- KEYS[1] = {tenant:ctl-job}:pr-cancel:<sha256(repository-id + NUL + pull)>
-- KEYS[2] = {tenant:ctl-job}:adm (slot-shape witness; not read)
-- ARGV[1] = now_ms
-- ARGV[2] = repository_id
-- ARGV[3] = pull_number
-- ARGV[4] = holder_id
-- ARGV[5] = ttl_ms
-- Returns expiry_ms or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local repository_id = tonumber(ARGV[2])
local pull_number = tonumber(ARGV[3])
local holder_id = ARGV[4]
local ttl_ms = tonumber(ARGV[5])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not repository_id or repository_id < 1 or repository_id > 9007199254740991 or repository_id % 1 ~= 0 or
  not pull_number or pull_number < 1 or pull_number > 9007199254740991 or pull_number % 1 ~= 0 or
  not holder_id or holder_id == '' or
  not ttl_ms or ttl_ms < 1 or ttl_ms > 9007199254740991 or ttl_ms % 1 ~= 0 or
  now_ms > 9007199254740991 - ttl_ms then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[2], ':adm')
local prefix = base and (base .. ':pr-cancel:') or ''
local digest = string.sub(KEYS[1], #prefix + 1)
if not base or not base:match('^%{[^{}]+%}$') or
  string.sub(KEYS[1], 1, #prefix) ~= prefix or
  #digest ~= 64 or not digest:match('^[0-9a-f]+$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local expires_at_ms = now_ms + ttl_ms
local cur_holder = redis.call('HGET', KEYS[1], 'holder_id')
local cur_expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at_ms')) or 0
if cur_expires > now_ms and cur_holder and cur_holder ~= holder_id then
  return redis.error_reply('ERR_ADMISSION_BARRIER_HELD')
end

redis.call('HSET', KEYS[1],
  'holder_id', holder_id,
  'repository_id', repository_id,
  'pull_number', pull_number,
  'expires_at_ms', expires_at_ms,
  'updated_ms', now_ms)
return expires_at_ms
