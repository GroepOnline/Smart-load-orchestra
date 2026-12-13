-- control_pr_admission_barrier_release.lua — release one exact pull-request admission barrier.
--
-- Single slot: the only key is in {tenant:ctl-job}.
-- KEYS[1] = {tenant:ctl-job}:pr-cancel:<sha256(repository-id + NUL + pull)>
-- KEYS[2] = {tenant:ctl-job}:adm (slot-shape witness; not read)
-- KEYS[3] = {tenant:ctl-job}:pr-cancel-report:<sha256(repository-id + NUL + pull + NUL + holder)>
-- ARGV[1] = now_ms
-- ARGV[2] = repository_id
-- ARGV[3] = pull_number
-- ARGV[4] = holder_id
-- ARGV[5] = recovery report JSON, or empty for a plain administrative release
-- ARGV[6] = recovery report ttl_ms
-- Returns 1 when released, 0 when already inactive/expired, or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local repository_id = tonumber(ARGV[2])
local pull_number = tonumber(ARGV[3])
local holder_id = ARGV[4]
local report_payload = ARGV[5]
local report_ttl_ms = tonumber(ARGV[6])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not repository_id or repository_id < 1 or repository_id > 9007199254740991 or repository_id % 1 ~= 0 or
  not pull_number or pull_number < 1 or pull_number > 9007199254740991 or pull_number % 1 ~= 0 or
  not holder_id or holder_id == '' or type(report_payload) ~= 'string' or
  (report_payload ~= '' and (not report_ttl_ms or report_ttl_ms < 1 or report_ttl_ms > 9007199254740991 or report_ttl_ms % 1 ~= 0)) then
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
local report_prefix = base and (base .. ':pr-cancel-report:') or ''
local report_digest = string.sub(KEYS[3], #report_prefix + 1)
if not base or not base:match('^%{[^{}]+%}$') or
  string.sub(KEYS[1], 1, #prefix) ~= prefix or
  #digest ~= 64 or not digest:match('^[0-9a-f]+$') or
  string.sub(KEYS[3], 1, #report_prefix) ~= report_prefix or
  #report_digest ~= 64 or not report_digest:match('^[0-9a-f]+$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur_holder = redis.call('HGET', KEYS[1], 'holder_id')
local cur_expires = tonumber(redis.call('HGET', KEYS[1], 'expires_at_ms')) or 0
if not cur_holder or cur_expires <= now_ms then
  if cur_holder then
    redis.call('DEL', KEYS[1])
  end
  return 0
end
if cur_holder ~= holder_id then
  return redis.error_reply('ERR_ADMISSION_BARRIER_HELD')
end
if report_payload ~= '' then
  redis.call('SET', KEYS[3], report_payload, 'PX', report_ttl_ms)
end
redis.call('DEL', KEYS[1])
return 1
