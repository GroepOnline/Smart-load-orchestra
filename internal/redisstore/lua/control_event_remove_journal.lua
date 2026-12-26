-- control_event_remove_journal.lua — revision-checked delete, same-slot
-- outbox journal write, and atomic secondary index cleanup for a KindEvent.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx
-- KEYS[3] = {tenant:ctl-event}:outbox:items
-- KEYS[4] = {tenant:ctl-event}:outbox:pending
-- KEYS[5] = {tenant:ctl-event}:outbox:expires
-- KEYS[6] = {tenant:ctl-event}:outbox:meta
-- KEYS[7] = old {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
-- KEYS[8] = old {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- ARGV[3] = now_ms
-- ARGV[4] = mutation/event id
-- ARGV[5] = journal payload
-- ARGV[6] = journal ttl ms
-- ARGV[7] = expected incarnation generation (empty = legacy unchecked)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 8 or #ARGV ~= 7 then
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

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local function has_prefix(key, prefix)
  return type(key) == 'string' and #key > #prefix and string.sub(key, 1, #prefix) == prefix
end

local base = strip_suffix(KEYS[2], ':idx')
local type_prefix = (base or '') .. ':idx:type:'
local job_prefix = (base or '') .. ':idx:job:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':outbox:items' or
  KEYS[4] ~= base .. ':outbox:pending' or
  KEYS[5] ~= base .. ':outbox:expires' or
  KEYS[6] ~= base .. ':outbox:meta' or
  not has_prefix(KEYS[7], type_prefix) or not has_prefix(KEYS[8], job_prefix) then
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
if KEYS[7] ~= base .. ':idx:type:none' then
  redis.call('ZREM', KEYS[7], id)
end
if KEYS[8] ~= base .. ':idx:job:none' then
  redis.call('ZREM', KEYS[8], id)
end

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return 1
