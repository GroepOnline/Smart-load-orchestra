-- control_approval_save_journal.lua — revision-checked CAS update, same-slot
-- outbox journal write, and atomic secondary index maintenance for an Approval.
--
-- Single slot: every key shares the {tenant:ctl-approval} hash tag.
-- KEYS[1] = {tenant:ctl-approval}:ent:<id>
-- KEYS[2] = {tenant:ctl-approval}:idx
-- KEYS[3] = {tenant:ctl-approval}:outbox:items
-- KEYS[4] = {tenant:ctl-approval}:outbox:pending
-- KEYS[5] = {tenant:ctl-approval}:outbox:expires
-- KEYS[6] = {tenant:ctl-approval}:outbox:meta
-- KEYS[7] = {tenant:ctl-approval}:idx:active:<old_sha256> (or :idx:active:none)
-- KEYS[8] = {tenant:ctl-approval}:idx:active:<new_sha256> (or :idx:active:none)
-- KEYS[9] = {tenant:ctl-approval}:idx:consumed
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match (integer >= 1)
-- ARGV[4] = payload
-- ARGV[5] = mutation/event id
-- ARGV[6] = journal payload
-- ARGV[7] = journal ttl ms
-- ARGV[8] = expected incarnation generation (empty = legacy unchecked)
-- ARGV[9] = is_active ('0' or '1')
-- ARGV[10] = consumed_token ('' when unconsumed)
-- Returns next_rev or redis.error_reply.

if #KEYS ~= 9 or #ARGV ~= 10 then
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
local consumed_token = ARGV[10]
if not id or id == '' or not payload or payload == '' or
  not mutation_id or mutation_id == '' or not journal or journal == '' or
  not ttl_ms or ttl_ms < 1 or
  (is_active ~= '0' and is_active ~= '1') or type(consumed_token) ~= 'string' then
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
  not valid_sha256_or_none(KEYS[8], active_prefix) or
  KEYS[9] ~= base .. ':idx:consumed' then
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
if consumed_token ~= '' then
  local owner = redis.call('HGET', KEYS[9], consumed_token)
  if owner and owner ~= id then
    return redis.error_reply('ERR_ALREADY_EXISTS')
  end
end

local next_rev = if_match + 1
redis.call('HSET', KEYS[1],
  'rev', next_rev,
  'payload', payload,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)

local active_none = active_prefix .. 'none'
if KEYS[7] ~= active_none and KEYS[7] ~= KEYS[8] then
  redis.call('ZREM', KEYS[7], id)
end
if KEYS[8] ~= active_none then
  if is_active == '1' then
    redis.call('ZADD', KEYS[8], 0, id)
  else
    redis.call('ZREM', KEYS[8], id)
  end
end

if old_token ~= '' and old_token ~= consumed_token then
  if redis.call('HGET', KEYS[9], old_token) == id then
    redis.call('HDEL', KEYS[9], old_token)
  end
end
if consumed_token ~= '' then
  redis.call('HSET', KEYS[9], consumed_token, id)
end

local seq = redis.call('HINCRBY', KEYS[6], 'seq', 1)
redis.call('HSET', KEYS[3], mutation_id, journal)
redis.call('ZADD', KEYS[4], seq, mutation_id)
redis.call('ZADD', KEYS[5], now_ms + ttl_ms, mutation_id)
return next_rev
