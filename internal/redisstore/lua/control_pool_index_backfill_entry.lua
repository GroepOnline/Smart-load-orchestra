-- control_pool_index_backfill_entry.lua — atomically recheck a System or Rule
-- entity's live pool_id before backfilling its same-slot pool secondary index.
--
-- Single slot: KEYS[1] and KEYS[2] share the {tenant:ctl-system} or
-- {tenant:ctl-rule} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:ent:<id>
-- KEYS[2] = {tenant:ctl-<kind>}:idx:pool:<expected_pool_id>
-- ARGV[1] = id
-- ARGV[2] = expected_pool_id
-- Returns:
--   0 = entity concurrently deleted (not indexed, do not retry)
--   1 = indexed into KEYS[2]
--   2 = entity pool_id changed concurrently (caller should reload and retry)
--   3 = entity payload malformed or missing id/pool_id (skipped, do not retry)

if #KEYS ~= 2 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local expected_pool = ARGV[2]
if type(id) ~= 'string' or id == '' or type(expected_pool) ~= 'string' or expected_pool == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[1], ':ent:' .. id)
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':idx:pool:' .. expected_pool then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return 0
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= id or
  type(decoded.pool_id) ~= 'string' or decoded.pool_id == '' then
  return 3
end

if decoded.pool_id ~= expected_pool then
  return 2
end

redis.call('ZADD', KEYS[2], 0, id)
return 1
