-- control_job_concurrency_promote.lua — atomically promote the oldest pending
-- workflow-concurrency job when the active holder has become empty.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag. The script only
-- moves the concurrency occupancy pointer; the queued Job entity itself is not
-- mutated, so no dynamic entity key is needed.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:conc:<sha256>
-- KEYS[3] = {tenant:ctl-job}:idx:conc_queued (optional for legacy 2-key callers)
-- ARGV[1] = concurrency group member (<repository_id>:<lower(group)>) (required iff #KEYS == 3)
-- Returns the promoted job id, an empty string when there is nothing to
-- promote, or redis.error_reply.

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

local has_conc_idx = false
local conc_group_member = nil
if #KEYS == 3 and #ARGV == 1 then
  has_conc_idx = true
  conc_group_member = ARGV[1]
  if type(conc_group_member) ~= 'string' or conc_group_member == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
elseif #KEYS ~= 2 or #ARGV ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] == base .. ':conc:none' or
  string.sub(KEYS[2], 1, #(base .. ':conc:')) ~= base .. ':conc:' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if has_conc_idx and KEYS[3] ~= base .. ':idx:conc_queued' then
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
  return ''
end
if #pending == 0 then
  if has_conc_idx then
    redis.call('ZREM', KEYS[3], conc_group_member)
  end
  return ''
end
local promoted = pending[1].id
table.remove(pending, 1)
redis.call('HSET', KEYS[2], 'holder', promoted)
if #pending == 0 then
  redis.call('HDEL', KEYS[2], 'pending')
else
  redis.call('HSET', KEYS[2], 'pending', cjson.encode(pending))
end
-- The promoted holder is still queued until dispatch succeeds.
if has_conc_idx then
  redis.call('ZADD', KEYS[3], 0, conc_group_member)
end
return promoted
