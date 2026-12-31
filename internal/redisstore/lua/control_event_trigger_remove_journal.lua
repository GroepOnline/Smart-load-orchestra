-- control_event_trigger_remove_journal.lua — revision-checked delete,
-- same-slot outbox journal write, and atomic enabled secondary index cleanup
-- for an EventTrigger.
--
-- Single slot: every key shares the {tenant:ctl-event-trigger} hash tag.
-- KEYS[1] = {tenant:ctl-event-trigger}:ent:<id>
-- KEYS[2] = {tenant:ctl-event-trigger}:idx
-- KEYS[3] = {tenant:ctl-event-trigger}:outbox:items
-- KEYS[4] = {tenant:ctl-event-trigger}:outbox:pending
-- KEYS[5] = {tenant:ctl-event-trigger}:outbox:expires
-- KEYS[6] = {tenant:ctl-event-trigger}:outbox:meta
-- KEYS[7] = {tenant:ctl-event-trigger}:idx:enabled:<sha256> (or :idx:enabled:none)
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- ARGV[3] = now_ms
-- ARGV[4] = mutation/event id
-- ARGV[5] = journal payload
-- ARGV[6] = journal ttl ms
-- ARGV[7] = expected incarnation generation (empty = legacy unchecked)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 7 or #ARGV ~= 7 then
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
local enabled_prefix = (base or '') .. ':idx:enabled:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':outbox:items' or
  KEYS[4] ~= base .. ':outbox:pending' or
  KEYS[5] ~= base .. ':outbox:expires' or
  KEYS[6] ~= base .. ':outbox:meta' or
  not valid_sha256_or_none(KEYS[7], enabled_prefix) then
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

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[7] ~= enabled_prefix .. 'none' then
  redis.call('ZREM', KEYS[7], id)
end

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return 1
