-- control_job_save_journal.lua — revision-checked Job CAS, admission counter move, and same-slot mutation journal.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:outbox:items
-- KEYS[6] = {tenant:ctl-job}:outbox:pending
-- KEYS[7] = {tenant:ctl-job}:outbox:expires
-- KEYS[8] = {tenant:ctl-job}:outbox:meta
-- KEYS[9] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- KEYS[10] = {tenant:ctl-job}:idx:conc_queued
-- KEYS[11] = {tenant:ctl-job}:idx:pr:<sha256> (old PR index or :idx:pr:none)
-- KEYS[12] = {tenant:ctl-job}:idx:pr:<sha256> (new PR index or :idx:pr:none)
-- KEYS[13] = {tenant:ctl-job}:idx:dedupe:<sha256> (old dedupe index or :idx:dedupe:none)
-- KEYS[14] = {tenant:ctl-job}:idx:dedupe:<sha256> (new dedupe index or :idx:dedupe:none)
-- KEYS[15] = {tenant:ctl-job}:idx:state:<state> (old state index or :idx:state:none)
-- KEYS[16] = {tenant:ctl-job}:idx:state:<state> (new state index or :idx:state:none)
-- KEYS[17] = {tenant:ctl-job}:idx:tenant:<sha256> (old tenant index or :idx:tenant:none)
-- KEYS[18] = {tenant:ctl-job}:idx:tenant:<sha256> (new tenant index or :idx:tenant:none)
-- KEYS[19] = {tenant:ctl-job}:idx:repo:<repository_id> (old repo index or :idx:repo:none)
-- KEYS[20] = {tenant:ctl-job}:idx:repo:<repository_id> (new repo index or :idx:repo:none)
-- KEYS[21] = {tenant:ctl-job}:idx:pool:<sha256> (old pool index or :idx:pool:none)
-- KEYS[22] = {tenant:ctl-job}:idx:pool:<sha256> (new pool index or :idx:pool:none)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match
-- ARGV[4] = payload
-- ARGV[5] = tenant_id
-- ARGV[6] = old admission class: queued|active|none
-- ARGV[7] = new admission class: queued|active|none
-- ARGV[8] = mutation/event id
-- ARGV[9] = journal payload
-- ARGV[10] = journal ttl ms
-- ARGV[11] = expected incarnation generation (empty = legacy unchecked)
-- ARGV[12] = concurrency guard enabled: 1 or empty
-- ARGV[13] = concurrency group member (<repository_id>:<lower(group)>) or empty
-- Returns next_rev or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local id = ARGV[2]
local if_match = tonumber(ARGV[3])
local payload = ARGV[4]
local tenant = ARGV[5]
local old_class = ARGV[6]
local new_class = ARGV[7]
local mutation_id = ARGV[8]
local journal = ARGV[9]
local ttl_ms = tonumber(ARGV[10])
local expected_generation = ARGV[11]
local concurrency_enabled = ARGV[12]
local conc_group_member = ARGV[13]
local function valid_class(v)
  return v == 'queued' or v == 'active' or v == 'none'
end
if #KEYS ~= 22 or not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not id or id == '' or not payload or payload == '' or not tenant or tenant == '' or
  not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 or
  not valid_class(old_class) or not valid_class(new_class) or
  not mutation_id or mutation_id == '' or not journal or journal == '' or not ttl_ms or ttl_ms < 1 or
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
  KEYS[5] ~= base .. ':outbox:items' or KEYS[6] ~= base .. ':outbox:pending' or
  KEYS[7] ~= base .. ':outbox:expires' or KEYS[8] ~= base .. ':outbox:meta' or
  (concurrency_enabled == '' and KEYS[9] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[9] == base .. ':conc:none' or string.sub(KEYS[9], 1, #(base .. ':conc:')) ~= base .. ':conc:')) or
  KEYS[10] ~= base .. ':idx:conc_queued' or
  not valid_sha256_or_none(KEYS[11], pr_idx_prefix) or
  not valid_sha256_or_none(KEYS[12], pr_idx_prefix) or
  not valid_sha256_or_none(KEYS[13], dedupe_idx_prefix) or
  not valid_sha256_or_none(KEYS[14], dedupe_idx_prefix) or
  not valid_state_or_none(KEYS[15], state_idx_prefix) or
  not valid_state_or_none(KEYS[16], state_idx_prefix) or
  not valid_sha256_or_none(KEYS[17], tenant_idx_prefix) or
  not valid_sha256_or_none(KEYS[18], tenant_idx_prefix) or
  not valid_repo_or_none(KEYS[19], repo_idx_prefix) or
  not valid_repo_or_none(KEYS[20], repo_idx_prefix) or
  not valid_sha256_or_none(KEYS[21], pool_idx_prefix) or
  not valid_sha256_or_none(KEYS[22], pool_idx_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end
local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

if expected_generation and expected_generation ~= '' then
  local generation = redis.call('HGET', KEYS[1], 'generation')
  if generation == false or generation ~= expected_generation then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
end

local holder = false
local pending = {}
if concurrency_enabled == '1' then
  holder = redis.call('HGET', KEYS[9], 'holder')
  if holder == '' then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  pending = decode_pending(redis.call('HGET', KEYS[9], 'pending'))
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

local next_rev = if_match + 1
redis.call('HSET', KEYS[1],
  'rev', next_rev,
  'payload', payload,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)

local tenant_key = cjson.encode(tenant)
local member_key = tenant_key .. ':' .. id
if old_class ~= 'none' and old_class ~= new_class then
  local cur_count = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':' .. old_class)) or 0
  if cur_count > 0 then
    redis.call('HSET', KEYS[3], tenant_key .. ':' .. old_class, string.format('%.0f', cur_count - 1))
  end
end
if new_class ~= 'none' and old_class ~= new_class then
  redis.call('HINCRBY', KEYS[3], tenant_key .. ':' .. new_class, 1)
end
if new_class == 'none' then
  redis.call('HDEL', KEYS[4], member_key)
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
      redis.call('HDEL', KEYS[9], 'holder')
    else
      redis.call('HSET', KEYS[9], 'holder', holder)
    end
    if #pending == 0 then
      redis.call('HDEL', KEYS[9], 'pending')
    else
      redis.call('HSET', KEYS[9], 'pending', cjson.encode(pending))
    end
    if conc_group_member ~= '' then
      if #pending > 0 or promoted then
        redis.call('ZADD', KEYS[10], 0, conc_group_member)
      elseif holder ~= false and redis.call('HGET', KEYS[4], tenant_key .. ':' .. holder) == 'queued' then
        redis.call('ZADD', KEYS[10], 0, conc_group_member)
      else
        redis.call('ZREM', KEYS[10], conc_group_member)
      end
    end
  end
else
  redis.call('HSET', KEYS[4], member_key, new_class)
  if concurrency_enabled == '1' and conc_group_member ~= '' then
    if new_class == 'queued' or #pending > 0 then
      redis.call('ZADD', KEYS[10], 0, conc_group_member)
    elseif holder ~= false and redis.call('HGET', KEYS[4], tenant_key .. ':' .. holder) == 'queued' then
      redis.call('ZADD', KEYS[10], 0, conc_group_member)
    else
      redis.call('ZREM', KEYS[10], conc_group_member)
    end
  end
end

if KEYS[11] ~= base .. ':idx:pr:none' and (new_class == 'none' or KEYS[11] ~= KEYS[12]) then
  redis.call('ZREM', KEYS[11], id)
end
if KEYS[12] ~= base .. ':idx:pr:none' then
  if new_class == 'none' then
    redis.call('ZREM', KEYS[12], id)
  else
    redis.call('ZADD', KEYS[12], 0, id)
  end
end

if KEYS[13] ~= base .. ':idx:dedupe:none' and (new_class ~= 'queued' or KEYS[13] ~= KEYS[14]) then
  redis.call('ZREM', KEYS[13], id)
end
if KEYS[14] ~= base .. ':idx:dedupe:none' then
  if new_class == 'queued' then
    redis.call('ZADD', KEYS[14], 0, id)
  else
    redis.call('ZREM', KEYS[14], id)
  end
end

if KEYS[15] ~= base .. ':idx:state:none' and KEYS[15] ~= KEYS[16] then
  redis.call('ZREM', KEYS[15], id)
end
if KEYS[16] ~= base .. ':idx:state:none' then
  redis.call('ZADD', KEYS[16], 0, id)
end

if KEYS[17] ~= base .. ':idx:tenant:none' and KEYS[17] ~= KEYS[18] then
  redis.call('ZREM', KEYS[17], id)
end
if KEYS[18] ~= base .. ':idx:tenant:none' then
  redis.call('ZADD', KEYS[18], 0, id)
end

if KEYS[19] ~= base .. ':idx:repo:none' and KEYS[19] ~= KEYS[20] then
  redis.call('ZREM', KEYS[19], id)
end
if KEYS[20] ~= base .. ':idx:repo:none' then
  redis.call('ZADD', KEYS[20], 0, id)
end

if KEYS[21] ~= base .. ':idx:pool:none' and KEYS[21] ~= KEYS[22] then
  redis.call('ZREM', KEYS[21], id)
end
if KEYS[22] ~= base .. ':idx:pool:none' then
  redis.call('ZADD', KEYS[22], 0, id)
end
local seq = redis.call('HINCRBY', KEYS[8], 'seq', 1)
redis.call('HSET', KEYS[5], mutation_id, journal)
redis.call('ZADD', KEYS[6], seq, mutation_id)
redis.call('ZADD', KEYS[7], now_ms + ttl_ms, mutation_id)
return next_rev
