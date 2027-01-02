-- control_attempt_save_journal.lua — revision-checked CAS update, same-slot
-- outbox journal write, and atomic active secondary index maintenance for an Attempt.
--
-- Single slot: every key shares the {tenant:ctl-attempt} hash tag.
-- KEYS[1] = {tenant:ctl-attempt}:ent:<id>
-- KEYS[2] = {tenant:ctl-attempt}:idx
-- KEYS[3] = {tenant:ctl-attempt}:outbox:items
-- KEYS[4] = {tenant:ctl-attempt}:outbox:pending
-- KEYS[5] = {tenant:ctl-attempt}:outbox:expires
-- KEYS[6] = {tenant:ctl-attempt}:outbox:meta
-- KEYS[7] = {tenant:ctl-attempt}:idx:active
-- KEYS[8] = {tenant:ctl-attempt}:rollup:cache_telemetry
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- ARGV[5] = mutation/event id
-- ARGV[6] = journal payload
-- ARGV[7] = journal ttl ms
-- ARGV[8] = expected incarnation generation (empty = legacy unchecked)
-- ARGV[9] = is_active ('0' or '1')
-- Returns next_rev or redis.error_reply.

if #KEYS ~= 8 or #ARGV ~= 9 then
  return redis.error_reply('ERR_BAD_INPUT')
end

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
local is_active = ARGV[9]
if not id or id == '' or not payload or payload == '' or
  not mutation_id or mutation_id == '' or not journal or journal == '' or
  not ttl_ms or ttl_ms < 1 or
  (is_active ~= '0' and is_active ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':outbox:items' or
  KEYS[4] ~= base .. ':outbox:pending' or
  KEYS[5] ~= base .. ':outbox:expires' or
  KEYS[6] ~= base .. ':outbox:meta' or
  KEYS[7] ~= base .. ':idx:active' or
  KEYS[8] ~= base .. ':rollup:cache_telemetry' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local existing = redis.call('HMGET', KEYS[1], 'rev', 'payload', 'generation')
local cur = existing[1]
local prev_payload = existing[2]
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

if expected_generation and expected_generation ~= '' then
  local generation = existing[3]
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
if is_active == '1' then
  redis.call('ZADD', KEYS[7], 0, id)
else
  redis.call('ZREM', KEYS[7], id)
end
apply_cache_telemetry_delta(8, prev_payload, payload)

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return next_rev
