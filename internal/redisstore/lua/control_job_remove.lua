-- control_job_remove.lua — revision-checked Job delete plus admission release.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- KEYS[6] = {tenant:ctl-job}:idx:conc_queued
-- KEYS[7] = {tenant:ctl-job}:idx:pr:<sha256> (or :idx:pr:none)
-- KEYS[8] = {tenant:ctl-job}:idx:dedupe:<sha256> (or :idx:dedupe:none)
-- KEYS[9] = {tenant:ctl-job}:idx:state:<state> (or :idx:state:none)
-- KEYS[10] = {tenant:ctl-job}:idx:tenant:<sha256> (or :idx:tenant:none)
-- KEYS[11] = {tenant:ctl-job}:idx:repo:<repository_id> (or :idx:repo:none)
-- KEYS[12] = {tenant:ctl-job}:idx:pool:<sha256> (or :idx:pool:none)
-- ARGV[1] = id
-- ARGV[2] = if_match
-- ARGV[3] = tenant_id
-- ARGV[4] = old admission class: queued|active|none
-- ARGV[5] = concurrency guard enabled: 1 or empty
-- ARGV[6] = concurrency group member (<repository_id>:<lower(group)>) or empty
-- Returns 1 or redis.error_reply.

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
local tenant = ARGV[3]
local old_class = ARGV[4]
local concurrency_enabled = ARGV[5]
local conc_group_member = ARGV[6]
if #KEYS ~= 12 or not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or
  if_match > 9007199254740991 or not tenant or tenant == '' or
  (old_class ~= 'queued' and old_class ~= 'active' and old_class ~= 'none') or
  (concurrency_enabled ~= '' and concurrency_enabled ~= '1') or
  type(conc_group_member) ~= 'string' or
  (concurrency_enabled == '' and conc_group_member ~= '') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local function decode_pending(raw)
  if raw == false or raw == '' then
    return {}
  end
  if string.sub(raw, 1, 1) ~= '[' or string.sub(raw, -1) ~= ']' then
    return nil
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' then
    return nil
  end
  local out = {}
  local seen = {}
  for i = 1, #decoded do
    local entry = decoded[i]
    if type(entry) ~= 'table' or type(entry.id) ~= 'string' or entry.id == '' or
      type(entry.since_ms) ~= 'number' or entry.since_ms < 0 or entry.since_ms % 1 ~= 0 or
      entry.since_ms > 9007199254740991 then
      return nil
    end
    if seen[entry.id] then
      return nil
    end
    seen[entry.id] = true
    out[i] = { id = entry.id, since_ms = entry.since_ms }
  end
  return out
end

local function remove_pending(pending, job_id)
  for i = 1, #pending do
    if pending[i].id == job_id then
      table.remove(pending, i)
      return true
    end
  end
  return false
end

local function valid_sha256_or_none(key, prefix)
  if type(key) ~= 'string' then
    return false
  end
  if key == prefix .. 'none' then
    return true
  end
  if string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local digest = string.sub(key, #prefix + 1)
  return #digest == 64 and digest:match('^[0-9a-f]+$') ~= nil
end

local function valid_state_or_none(key, prefix)
  if type(key) ~= 'string' or string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local v = string.sub(key, #prefix + 1)
  return v == 'none' or v == 'queued' or v == 'dispatching' or v == 'running' or
    v == 'reconciling' or v == 'succeeded' or v == 'failed' or v == 'cancelled'
end

local function valid_repo_or_none(key, prefix)
  if type(key) ~= 'string' then
    return false
  end
  if key == prefix .. 'none' then
    return true
  end
  if string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local raw = string.sub(key, #prefix + 1)
  if not raw:match('^[1-9][0-9]*$') then
    return false
  end
  local n = tonumber(raw)
  return n ~= nil and n >= 1 and n <= 9007199254740991
end

local base = strip_suffix(KEYS[2], ':idx')
local pr_idx_prefix = base and (base .. ':idx:pr:') or ''
local dedupe_idx_prefix = base and (base .. ':idx:dedupe:') or ''
local state_idx_prefix = base and (base .. ':idx:state:') or ''
local tenant_idx_prefix = base and (base .. ':idx:tenant:') or ''
local repo_idx_prefix = base and (base .. ':idx:repo:') or ''
local pool_idx_prefix = base and (base .. ':idx:pool:') or ''
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or
  (concurrency_enabled == '' and KEYS[5] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[5] == base .. ':conc:none' or string.sub(KEYS[5], 1, #(base .. ':conc:')) ~= base .. ':conc:')) or
  KEYS[6] ~= base .. ':idx:conc_queued' or
  not valid_sha256_or_none(KEYS[7], pr_idx_prefix) or
  not valid_sha256_or_none(KEYS[8], dedupe_idx_prefix) or
  not valid_state_or_none(KEYS[9], state_idx_prefix) or
  not valid_sha256_or_none(KEYS[10], tenant_idx_prefix) or
  not valid_repo_or_none(KEYS[11], repo_idx_prefix) or
  not valid_sha256_or_none(KEYS[12], pool_idx_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end
local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

local holder = false
local pending = {}
if concurrency_enabled == '1' then
  holder = redis.call('HGET', KEYS[5], 'holder')
  if holder == '' then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  pending = decode_pending(redis.call('HGET', KEYS[5], 'pending'))
  if pending == nil then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  if holder ~= false then
    for i = 1, #pending do
      if pending[i].id == holder then
        return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
      end
    end
  end
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
local tenant_key = cjson.encode(tenant)
if concurrency_enabled == '1' then
  remove_pending(pending, id)
  local promoted = false
  if holder == id then
    if #pending > 0 then
      holder = pending[1].id
      table.remove(pending, 1)
      promoted = true
    else
      holder = false
    end
  end
  if holder == false then
    redis.call('HDEL', KEYS[5], 'holder')
  else
    redis.call('HSET', KEYS[5], 'holder', holder)
  end
  if #pending == 0 then
    redis.call('HDEL', KEYS[5], 'pending')
  else
    redis.call('HSET', KEYS[5], 'pending', cjson.encode(pending))
  end
  if conc_group_member ~= '' then
    if #pending > 0 or promoted then
      redis.call('ZADD', KEYS[6], 0, conc_group_member)
    elseif holder ~= false and redis.call('HGET', KEYS[4], tenant_key .. ':' .. holder) == 'queued' then
      redis.call('ZADD', KEYS[6], 0, conc_group_member)
    else
      redis.call('ZREM', KEYS[6], conc_group_member)
    end
  end
end
if KEYS[7] ~= base .. ':idx:pr:none' then
  redis.call('ZREM', KEYS[7], id)
end
if KEYS[8] ~= base .. ':idx:dedupe:none' then
  redis.call('ZREM', KEYS[8], id)
end
if KEYS[9] ~= base .. ':idx:state:none' then
  redis.call('ZREM', KEYS[9], id)
end
if KEYS[10] ~= base .. ':idx:tenant:none' then
  redis.call('ZREM', KEYS[10], id)
end
if KEYS[11] ~= base .. ':idx:repo:none' then
  redis.call('ZREM', KEYS[11], id)
end
if KEYS[12] ~= base .. ':idx:pool:none' then
  redis.call('ZREM', KEYS[12], id)
end
if old_class ~= 'none' then
  local member_key = tenant_key .. ':' .. id
  local cur_count = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':' .. old_class)) or 0
  if cur_count > 0 then
    redis.call('HSET', KEYS[3], tenant_key .. ':' .. old_class, string.format('%.0f', cur_count - 1))
  end
  redis.call('HDEL', KEYS[4], member_key)
end
return 1
