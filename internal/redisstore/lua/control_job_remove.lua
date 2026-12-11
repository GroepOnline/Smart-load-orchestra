-- control_job_remove.lua — revision-checked Job delete plus admission release.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- ARGV[1] = id
-- ARGV[2] = if_match
-- ARGV[3] = tenant_id
-- ARGV[4] = old admission class: queued|active|none
-- ARGV[5] = concurrency guard enabled: 1 or empty
-- Returns 1 or redis.error_reply.

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
local tenant = ARGV[3]
local old_class = ARGV[4]
local concurrency_enabled = ARGV[5]
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or
  if_match > 9007199254740991 or not tenant or tenant == '' or
  (old_class ~= 'queued' and old_class ~= 'active' and old_class ~= 'none') or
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
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or
  (concurrency_enabled == '' and KEYS[5] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[5] == base .. ':conc:none' or string.sub(KEYS[5], 1, #(base .. ':conc:')) ~= base .. ':conc:')) then
  return redis.error_reply('ERR_BAD_INPUT')
end
local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if concurrency_enabled == '1' and redis.call('HGET', KEYS[5], 'holder') == id then
  redis.call('DEL', KEYS[5])
end
if old_class ~= 'none' then
  local tenant_key = cjson.encode(tenant)
  local member_key = tenant_key .. ':' .. id
  local cur_count = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':' .. old_class)) or 0
  if cur_count > 0 then
    redis.call('HSET', KEYS[3], tenant_key .. ':' .. old_class, string.format('%.0f', cur_count - 1))
  end
  redis.call('HDEL', KEYS[4], member_key)
end
return 1
