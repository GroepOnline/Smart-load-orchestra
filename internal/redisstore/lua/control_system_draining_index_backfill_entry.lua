-- control_system_draining_index_backfill_entry.lua — atomically recheck a
-- System entity's live draining status and drain_deadline_at before backfilling
-- its same-slot draining secondary index.
--
-- Single slot: KEYS[1] and KEYS[2] share the {tenant:ctl-system} hash tag.
-- KEYS[1] = {tenant:ctl-system}:ent:<id>
-- KEYS[2] = {tenant:ctl-system}:idx:draining
-- ARGV[1] = id
-- ARGV[2] = expected_deadline_rfc3339
-- ARGV[3] = deadline_ms
-- Returns:
--   0 = entity concurrently deleted or no longer draining with deadline
--   1 = indexed into KEYS[2]
--   2 = entity drain_deadline_at changed concurrently (caller should reload and retry)
--   3 = entity payload malformed or missing id (skipped, do not retry)

if #KEYS ~= 2 or #ARGV ~= 3 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local expected_deadline = ARGV[2]
local deadline_ms = tonumber(ARGV[3])
if type(id) ~= 'string' or id == '' or type(expected_deadline) ~= 'string' or expected_deadline == ''
  or not deadline_ms or math.abs(deadline_ms) > 9007199254740991 or deadline_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':ent:' .. id)
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] ~= base .. ':idx:draining' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return 0
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= id then
  return 3
end

if decoded.status ~= 'draining' or type(decoded.drain_deadline_at) ~= 'string' or decoded.drain_deadline_at == '' then
  return 0
end

if decoded.drain_deadline_at ~= expected_deadline then
  return 2
end

redis.call('ZADD', KEYS[2], deadline_ms, id)
return 1
