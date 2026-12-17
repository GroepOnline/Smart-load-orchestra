-- control_job_concurrency_prune.lua — atomically prune a workflow-concurrency
-- group from {tenant:ctl-job}:idx:conc_queued only if it still has no waiting
-- jobs and either has no holder or is still held only by expected_active_holder.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:conc:<sha256>
-- KEYS[3] = {tenant:ctl-job}:idx:conc_queued
-- ARGV[1] = concurrency group member (<repository_id>:<lower(group)>)
-- ARGV[2] = expected active (non-queued) holder job id, or empty string
-- Returns 1 when pruned, 0 when retained, or redis.error_reply.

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

if #KEYS ~= 3 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local conc_group_member = ARGV[1]
local expected_active_holder = ARGV[2]
if type(conc_group_member) ~= 'string' or conc_group_member == '' or
  type(expected_active_holder) ~= 'string' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] == base .. ':conc:none' or
  string.sub(KEYS[2], 1, #(base .. ':conc:')) ~= base .. ':conc:' or
  KEYS[3] ~= base .. ':idx:conc_queued' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local holder = redis.call('HGET', KEYS[2], 'holder')
if holder == '' then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end
local pending = decode_pending(redis.call('HGET', KEYS[2], 'pending'))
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
if #pending > 0 then
  return 0
end
if holder == false or (expected_active_holder ~= '' and holder == expected_active_holder) then
  redis.call('ZREM', KEYS[3], conc_group_member)
  return 1
end
return 0
