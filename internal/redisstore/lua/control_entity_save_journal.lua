-- control_entity_save_journal.lua — revision-checked CAS update and same-slot outbox journal write.
--
-- Single slot: KEYS[1]..KEYS[7] share the same {tenant:ctl-...} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:ent:<id>
-- KEYS[2] = {tenant:ctl-<kind>}:idx
-- KEYS[3] = {tenant:ctl-<kind>}:outbox:items
-- KEYS[4] = {tenant:ctl-<kind>}:outbox:pending
-- KEYS[5] = {tenant:ctl-<kind>}:outbox:expires
-- KEYS[6] = {tenant:ctl-<kind>}:outbox:meta
-- KEYS[7] = {tenant:ctl-<kind>}:meta
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- ARGV[5] = mutation/event id
-- ARGV[6] = journal payload
-- ARGV[7] = journal ttl ms
-- ARGV[8] = expected incarnation generation (empty = legacy unchecked)
-- Returns next_rev or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local if_match = tonumber(ARGV[3])
local payload = ARGV[4]
local mutation_id = ARGV[5]
local journal = ARGV[6]
local ttl_ms = tonumber(ARGV[7])
local expected_generation = ARGV[8]
if not id or id == '' or not payload or payload == '' or not mutation_id or mutation_id == '' or not journal or journal == '' or not ttl_ms or ttl_ms < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or KEYS[3] ~= base .. ':outbox:items' or KEYS[4] ~= base .. ':outbox:pending' or KEYS[5] ~= base .. ':outbox:expires' or KEYS[6] ~= base .. ':outbox:meta' or KEYS[7] ~= base .. ':meta' then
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

local next_rev = if_match + 1
redis.call('HSET', KEYS[1],
  'rev', next_rev,
  'payload', payload,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
redis.call('HINCRBY', KEYS[7], 'kind_rev', 1)
return next_rev
