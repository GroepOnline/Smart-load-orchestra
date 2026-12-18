-- control_job_index_backfill_entry.lua — atomically recheck a Job entity's
-- live state before backfilling its same-slot secondary indexes.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx:pr:<sha256> (or :idx:pr:none when unused)
-- KEYS[3] = {tenant:ctl-job}:idx:dedupe:<sha256> (or :idx:dedupe:none when unused)
-- KEYS[4] = {tenant:ctl-job}:idx:conc_queued
-- KEYS[5] = {tenant:ctl-job}:idx:state:<state> (or :idx:state:none)
-- KEYS[6] = {tenant:ctl-job}:idx:tenant:<sha256> (or :idx:tenant:none)
-- KEYS[7] = {tenant:ctl-job}:idx:repo:<repository_id> (or :idx:repo:none)
-- KEYS[8] = {tenant:ctl-job}:idx:pool:<sha256> (or :idx:pool:none)
-- ARGV[1] = job_id
-- ARGV[2] = concurrency group member (<repository_id>:<lower(group)>) or empty
-- ARGV[3] = expected job state
-- ARGV[4] = expected tenant_id
-- ARGV[5] = expected repository_id (0 when absent)
-- ARGV[6] = expected pool_id
-- Returns a 5-element array [pr_indexed, dedupe_indexed, conc_indexed, filter_indexed, retry] (0 or 1 each) or redis.error_reply.

if #KEYS ~= 8 or #ARGV ~= 6 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local job_id = ARGV[1]
local conc_group_member = ARGV[2]
local expected_state = ARGV[3]
local expected_tenant = ARGV[4]
local expected_repo_id = tonumber(ARGV[5])
local expected_pool = ARGV[6]
if type(job_id) ~= 'string' or job_id == '' or type(conc_group_member) ~= 'string' or
  type(expected_state) ~= 'string' or type(expected_tenant) ~= 'string' or
  not expected_repo_id or expected_repo_id < 0 or expected_repo_id % 1 ~= 0 or expected_repo_id > 9007199254740991 or
  type(expected_pool) ~= 'string' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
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

local base = strip_suffix(KEYS[4], ':idx:conc_queued')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. job_id or
  not valid_sha256_or_none(KEYS[2], base .. ':idx:pr:') or
  not valid_sha256_or_none(KEYS[3], base .. ':idx:dedupe:') or
  not valid_state_or_none(KEYS[5], base .. ':idx:state:') or
  not valid_sha256_or_none(KEYS[6], base .. ':idx:tenant:') or
  not valid_repo_or_none(KEYS[7], base .. ':idx:repo:') or
  not valid_sha256_or_none(KEYS[8], base .. ':idx:pool:') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return { 0, 0, 0, 0, 0 }
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= job_id then
  return redis.error_reply('ERR_BAD_INPUT')
end

local state = decoded.state or ''
local tenant_id = decoded.tenant_id or ''
local pool_id = decoded.pool_id or ''
local repo_id = 0
if type(decoded.impact) == 'table' and type(decoded.impact.repository_id) == 'number' and decoded.impact.repository_id >= 1 then
  repo_id = decoded.impact.repository_id
end
if state ~= expected_state or tenant_id ~= expected_tenant or pool_id ~= expected_pool or repo_id ~= expected_repo_id then
  return { 0, 0, 0, 0, 1 }
end

local pr_indexed = 0
local dedupe_indexed = 0
local conc_indexed = 0
local filter_indexed = 0

if KEYS[5] ~= base .. ':idx:state:none' then
  redis.call('ZADD', KEYS[5], 0, job_id)
  filter_indexed = 1
end
if KEYS[6] ~= base .. ':idx:tenant:none' then
  redis.call('ZADD', KEYS[6], 0, job_id)
  filter_indexed = 1
end
if KEYS[7] ~= base .. ':idx:repo:none' then
  redis.call('ZADD', KEYS[7], 0, job_id)
  filter_indexed = 1
end
if KEYS[8] ~= base .. ':idx:pool:none' then
  redis.call('ZADD', KEYS[8], 0, job_id)
  filter_indexed = 1
end

local nonterminal = state == 'queued' or state == 'dispatching' or
  state == 'running' or state == 'reconciling'
if nonterminal then
  if KEYS[2] ~= base .. ':idx:pr:none' then
    redis.call('ZADD', KEYS[2], 0, job_id)
    pr_indexed = 1
  end

  if state == 'queued' then
    if KEYS[3] ~= base .. ':idx:dedupe:none' then
      redis.call('ZADD', KEYS[3], 0, job_id)
      dedupe_indexed = 1
    end
    if conc_group_member ~= '' then
      redis.call('ZADD', KEYS[4], 0, conc_group_member)
      conc_indexed = 1
    end
  end
end

return { pr_indexed, dedupe_indexed, conc_indexed, filter_indexed, 0 }
