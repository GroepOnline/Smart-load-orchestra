-- control_job_matrix_reconcile.lua — atomically release terminal matrix cell
-- slots, promote queued pending cells up to max_parallel, and optionally prune
-- finished matrix groups from {tenant:ctl-job}:idx:matrix_active.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:matrix:<group_id>
-- KEYS[3] = {tenant:ctl-job}:idx:matrix_active
-- ARGV[1] = group_id
-- ARGV[2] = JSON array of terminal/missing job IDs to remove from active/pending
-- ARGV[3] = prune flag ('0' or '1')
-- Returns JSON array of newly promoted job IDs or redis.error_reply.

local group_id = ARGV[1]
local terminal_json = ARGV[2]
local prune = ARGV[3]

if #KEYS ~= 3 or type(group_id) ~= 'string' or group_id == '' or
  type(terminal_json) ~= 'string' or terminal_json == '' or
  (prune ~= '0' and prune ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':matrix:' .. group_id or
  KEYS[3] ~= base .. ':idx:matrix_active' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local ok_term, terminal_list = pcall(cjson.decode, terminal_json)
if not ok_term or type(terminal_list) ~= 'table' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[2]) == 0 then
  if prune == '1' then
    redis.call('ZREM', KEYS[3], group_id)
  end
  return '[]'
end

local terminal_set = {}
for _, id in ipairs(terminal_list) do
  if type(id) ~= 'string' or id == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  terminal_set[id] = true
end

local function decode_id_list(raw)
  if raw == false or raw == nil or raw == '' then
    return {}
  end
  local ok, parsed = pcall(cjson.decode, raw)
  if not ok or type(parsed) ~= 'table' then
    return nil
  end
  return parsed
end

local max_parallel = tonumber(redis.call('HGET', KEYS[2], 'max_parallel')) or 0
local active = decode_id_list(redis.call('HGET', KEYS[2], 'active'))
local pending = decode_id_list(redis.call('HGET', KEYS[2], 'pending'))
if active == nil or pending == nil then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end

local next_active = {}
for _, id in ipairs(active) do
  if not terminal_set[id] then
    table.insert(next_active, id)
  end
end

local next_pending = {}
for _, id in ipairs(pending) do
  if not terminal_set[id] then
    table.insert(next_pending, id)
  end
end

local promoted = {}
if prune ~= '1' and max_parallel > 0 then
  while #next_active < max_parallel and #next_pending > 0 do
    local candidate = table.remove(next_pending, 1)
    table.insert(next_active, candidate)
    table.insert(promoted, candidate)
  end
end

local function encode_id_list(list)
  if #list == 0 then
    return '[]'
  end
  return cjson.encode(list)
end

redis.call('HSET', KEYS[2],
  'active', encode_id_list(next_active),
  'pending', encode_id_list(next_pending))

if prune == '1' then
  redis.call('ZREM', KEYS[3], group_id)
end

return encode_id_list(promoted)
