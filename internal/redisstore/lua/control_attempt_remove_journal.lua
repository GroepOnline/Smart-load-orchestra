-- control_attempt_remove_journal.lua — revision-checked delete, same-slot
-- outbox journal write, and atomic job/active secondary index cleanup for an Attempt.
--
-- Single slot: every key shares the {tenant:ctl-attempt} hash tag.
-- KEYS[1] = {tenant:ctl-attempt}:ent:<id>
-- KEYS[2] = {tenant:ctl-attempt}:idx
-- KEYS[3] = {tenant:ctl-attempt}:outbox:items
-- KEYS[4] = {tenant:ctl-attempt}:outbox:pending
-- KEYS[5] = {tenant:ctl-attempt}:outbox:expires
-- KEYS[6] = {tenant:ctl-attempt}:outbox:meta
-- KEYS[7] = {tenant:ctl-attempt}:idx:job:<jobID> (or :idx:job:none)
-- KEYS[8] = {tenant:ctl-attempt}:idx:active
-- KEYS[9] = {tenant:ctl-attempt}:rollup:cache_telemetry
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- ARGV[3] = now_ms
-- ARGV[4] = mutation/event id
-- ARGV[5] = journal payload
-- ARGV[6] = journal ttl ms
-- ARGV[7] = expected incarnation generation (empty = legacy unchecked)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 9 or #ARGV ~= 7 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local mutation_id = ARGV[4]
local journal = ARGV[5]
local ttl_ms = tonumber(ARGV[6])
local expected_generation = ARGV[7]
if not id or id == '' or not mutation_id or mutation_id == '' or not journal or journal == '' or
  not now_ms or not ttl_ms or ttl_ms < 1 or
  not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':idx')
local job_prefix = (base or '') .. ':idx:job:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':outbox:items' or
  KEYS[4] ~= base .. ':outbox:pending' or
  KEYS[5] ~= base .. ':outbox:expires' or
  KEYS[6] ~= base .. ':outbox:meta' or
  type(KEYS[7]) ~= 'string' or #KEYS[7] <= #job_prefix or string.sub(KEYS[7], 1, #job_prefix) ~= job_prefix or
  KEYS[8] ~= base .. ':idx:active' or
  KEYS[9] ~= base .. ':rollup:cache_telemetry' then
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

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[7] ~= job_prefix .. 'none' then
  redis.call('ZREM', KEYS[7], id)
end
redis.call('ZREM', KEYS[8], id)
apply_cache_telemetry_delta(9, prev_payload, '')

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return 1
