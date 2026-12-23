-- control_approval_remove_journal.lua — revision-checked delete, same-slot
-- outbox journal write, and atomic secondary index cleanup for an Approval.
--
-- Single slot: every key shares the {tenant:ctl-approval} hash tag.
-- KEYS[1] = {tenant:ctl-approval}:ent:<id>
-- KEYS[2] = {tenant:ctl-approval}:idx
-- KEYS[3] = {tenant:ctl-approval}:outbox:items
-- KEYS[4] = {tenant:ctl-approval}:outbox:pending
-- KEYS[5] = {tenant:ctl-approval}:outbox:expires
-- KEYS[6] = {tenant:ctl-approval}:outbox:meta
-- KEYS[7] = {tenant:ctl-approval}:idx:active:<sha256> (or :idx:active:none)
-- KEYS[8] = {tenant:ctl-approval}:idx:consumed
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

local function valid_sha256_or_none(key, prefix)
  if type(key) ~= 'string' then
    return false
  end
  if key == prefix .. 'none' then
    return true
  end
  if string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local digest = string.sub(key, #prefix + 1)
  return #digest == 64 and digest:match('^[0-9a-f]+$') ~= nil
end

local function extract_consumed_token(raw)
  if raw == false or raw == '' then
    return ''
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' or type(decoded.consumption) ~= 'table' then
    return ''
  end
  if type(decoded.consumption.token) == 'string' then
    return decoded.consumption.token
  end
  return ''
end

local base = strip_suffix(KEYS[2], ':idx')
local active_prefix = (base or '') .. ':idx:active:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':outbox:items' or
  KEYS[4] ~= base .. ':outbox:pending' or
  KEYS[5] ~= base .. ':outbox:expires' or
  KEYS[6] ~= base .. ':outbox:meta' or
  not valid_sha256_or_none(KEYS[7], active_prefix) or
  KEYS[8] ~= base .. ':idx:consumed' then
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

local old_payload = redis.call('HGET', KEYS[1], 'payload')
local old_token = extract_consumed_token(old_payload)

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[7] ~= active_prefix .. 'none' then
  redis.call('ZREM', KEYS[7], id)
end
if old_token ~= '' then
  if redis.call('HGET', KEYS[8], old_token) == id then
    redis.call('HDEL', KEYS[8], old_token)
  end
end

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return 1
