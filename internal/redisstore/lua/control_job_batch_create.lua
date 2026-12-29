-- control_job_batch_create.lua — atomically admit and create a batch of queued
-- Job entities and their dependency reverse-index edges in one single-slot
-- Valkey transition.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:adm
-- KEYS[3] = {tenant:ctl-job}:adm_members
-- KEYS[4] = {tenant:ctl-job}:idx:deps_waiting
-- KEYS[5] = {tenant:ctl-job}:idx:state:queued
-- For each job i = 1..N (8 keys per job starting at base_idx = 6 + (i-1)*8):
--   KEYS[base_idx + 0] = {tenant:ctl-job}:ent:<id>
--   KEYS[base_idx + 1] = {tenant:ctl-job}:life:<id>
--   KEYS[base_idx + 2] = {tenant:ctl-job}:idx:pr:<sha256|none>
--   KEYS[base_idx + 3] = {tenant:ctl-job}:idx:dedupe:<sha256|none>
--   KEYS[base_idx + 4] = {tenant:ctl-job}:idx:tenant:<sha256|none>
--   KEYS[base_idx + 5] = {tenant:ctl-job}:idx:repo:<id|none>
--   KEYS[base_idx + 6] = {tenant:ctl-job}:idx:pool:<sha256|none>
--   KEYS[base_idx + 7] = {tenant:ctl-job}:pr-cancel:<sha256|none>
-- Remaining KEYS[6 + N*8 .. #KEYS] = unique {tenant:ctl-job}:dep:down:<upstream_id>
--
-- ARGV[1] = now_ms
-- ARGV[2] = tenant_id
-- ARGV[3] = max_queued (0 = unlimited)
-- ARGV[4] = JSON array of {id, payload, dep_key_indices}
-- Returns N (number of created jobs) or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local tenant = ARGV[2]
local max_queued = tonumber(ARGV[3])
local items_json = ARGV[4]
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not tenant or tenant == '' or
  not max_queued or max_queued < 0 or max_queued % 1 ~= 0 or
  not items_json or items_json == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local ok_items, items = pcall(cjson.decode, items_json)
if not ok_items or type(items) ~= 'table' or #items == 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local count = #items
local dep_keys_start = 6 + count * 8
if #KEYS < dep_keys_start - 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':adm' or
  KEYS[3] ~= base .. ':adm_members' or
  KEYS[4] ~= base .. ':idx:deps_waiting' or
  KEYS[5] ~= base .. ':idx:state:queued' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local down_prefix = base .. ':dep:down:'
for k = dep_keys_start, #KEYS do
  if string.sub(KEYS[k], 1, #down_prefix) ~= down_prefix or #KEYS[k] <= #down_prefix then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local tenant_key = string.len(tenant) .. ':' .. tenant

-- Phase 1: validate all keys, non-existence, PR barriers, and tenant quota up front.
local seen_ids = {}
for i = 1, count do
  local item = items[i]
  if type(item) ~= 'table' or type(item.id) ~= 'string' or item.id == '' or
    type(item.payload) ~= 'string' or item.payload == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  if seen_ids[item.id] then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen_ids[item.id] = true

  local b = 6 + (i - 1) * 8
  if KEYS[b] ~= base .. ':ent:' .. item.id or
    KEYS[b + 1] ~= base .. ':life:' .. item.id or
    not valid_sha256_or_none(base .. ':idx:pr:', KEYS[b + 2]) or
    not valid_sha256_or_none(base .. ':idx:dedupe:', KEYS[b + 3]) or
    not valid_sha256_or_none(base .. ':idx:tenant:', KEYS[b + 4]) or
    not valid_repo_or_none(base .. ':idx:repo:', KEYS[b + 5]) or
    not valid_sha256_or_none(base .. ':idx:pool:', KEYS[b + 6]) or
    not valid_sha256_or_none(base .. ':pr-cancel:', KEYS[b + 7]) then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  if redis.call('EXISTS', KEYS[b]) == 1 then
    return redis.error_reply('ERR_ALREADY_EXISTS')
  end
  if KEYS[b + 7] ~= base .. ':pr-cancel:none' and redis.call('EXISTS', KEYS[b + 7]) == 1 then
    return redis.error_reply('ERR_STATE_CONFLICT')
  end
  if item.dep_key_indices ~= nil then
    if type(item.dep_key_indices) ~= 'table' then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    for j = 1, #item.dep_key_indices do
      local idx = tonumber(item.dep_key_indices[j])
      if not idx or idx % 1 ~= 0 or idx < dep_keys_start or idx > #KEYS then
        return redis.error_reply('ERR_BAD_INPUT')
      end
    end
  end
end

local current_queued = tonumber(redis.call('HGET', KEYS[2], tenant_key .. ':queued')) or 0
if max_queued > 0 and current_queued + count > max_queued then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end

-- Phase 2: commit all jobs, admission counters, secondary indexes, and reverse dep edges.
for i = 1, count do
  local item = items[i]
  local b = 6 + (i - 1) * 8
  local member_key = tenant_key .. ':' .. item.id
  local generation = redis.call('HINCRBY', KEYS[b + 1], 'value', 1)
  redis.call('HSET', KEYS[b],
    'id', item.id,
    'rev', 1,
    'generation', generation,
    'payload', item.payload,
    'created_ms', now_ms,
    'updated_ms', now_ms)
  redis.call('ZADD', KEYS[1], 0, item.id)
  redis.call('HSET', KEYS[3], member_key, 'queued')
  redis.call('ZADD', KEYS[5], 0, item.id)
  if KEYS[b + 2] ~= base .. ':idx:pr:none' then
    redis.call('ZADD', KEYS[b + 2], 0, item.id)
  end
  if KEYS[b + 3] ~= base .. ':idx:dedupe:none' then
    redis.call('ZADD', KEYS[b + 3], 0, item.id)
  end
  if KEYS[b + 4] ~= base .. ':idx:tenant:none' then
    redis.call('ZADD', KEYS[b + 4], 0, item.id)
  end
  if KEYS[b + 5] ~= base .. ':idx:repo:none' then
    redis.call('ZADD', KEYS[b + 5], 0, item.id)
  end
  if KEYS[b + 6] ~= base .. ':idx:pool:none' then
    redis.call('ZADD', KEYS[b + 6], 0, item.id)
  end
  if item.dep_key_indices ~= nil and #item.dep_key_indices > 0 then
    for j = 1, #item.dep_key_indices do
      local dep_idx = item.dep_key_indices[j]
      redis.call('ZADD', KEYS[dep_idx], 0, item.id)
    end
    redis.call('ZADD', KEYS[4], 0, item.id)
  end
end
redis.call('HINCRBY', KEYS[2], tenant_key .. ':queued', count)
return count
