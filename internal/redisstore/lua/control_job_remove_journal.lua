-- control_job_remove_journal.lua — revision-checked Job delete, admission release, and same-slot mutation journal.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:outbox:items
-- KEYS[6] = {tenant:ctl-job}:outbox:pending
-- KEYS[7] = {tenant:ctl-job}:outbox:expires
-- KEYS[8] = {tenant:ctl-job}:outbox:meta
-- KEYS[9] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- ARGV[1] = id
-- ARGV[2] = if_match
-- ARGV[3] = tenant_id
-- ARGV[4] = old admission class: queued|active|none
-- ARGV[5] = now_ms
-- ARGV[6] = mutation/event id
-- ARGV[7] = journal payload
-- ARGV[8] = journal ttl ms
-- ARGV[9] = expected incarnation generation (empty = legacy unchecked)
-- ARGV[10] = concurrency guard enabled: 1 or empty
-- Returns 1 or redis.error_reply.

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
local tenant = ARGV[3]
local old_class = ARGV[4]
local now_ms = tonumber(ARGV[5])
local mutation_id = ARGV[6]
local journal = ARGV[7]
local ttl_ms = tonumber(ARGV[8])
local expected_generation = ARGV[9]
local concurrency_enabled = ARGV[10]
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or
  if_match > 9007199254740991 or not tenant or tenant == '' or
  (old_class ~= 'queued' and old_class ~= 'active' and old_class ~= 'none') or
  not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not mutation_id or mutation_id == '' or not journal or journal == '' or not ttl_ms or ttl_ms < 1 or
  (concurrency_enabled ~= '' and concurrency_enabled ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or
  KEYS[5] ~= base .. ':outbox:items' or KEYS[6] ~= base .. ':outbox:pending' or
  KEYS[7] ~= base .. ':outbox:expires' or KEYS[8] ~= base .. ':outbox:meta' or
  (concurrency_enabled == '' and KEYS[9] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[9] == base .. ':conc:none' or string.sub(KEYS[9], 1, #(base .. ':conc:')) ~= base .. ':conc:')) then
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
if concurrency_enabled == '1' and redis.call('HGET', KEYS[9], 'holder') == id then
  redis.call('DEL', KEYS[9])
end
if old_class ~= 'none' then
  local tenant_key = cjson.encode(tenant)
  local member_key = tenant_key .. ':' .. id
  local cur_count = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':' .. old_class)) or 0
  if cur_count > 0 then
    redis.call('HSET', KEYS[3], tenant_key .. ':' .. old_class, string.format('%.0f', cur_count - 1))
  end
  redis.call('HDEL', KEYS[4], member_key)
end
local seq = redis.call('HINCRBY', KEYS[8], 'seq', 1)
redis.call('HSET', KEYS[5], mutation_id, journal)
redis.call('ZADD', KEYS[6], seq, mutation_id)
redis.call('ZADD', KEYS[7], now_ms + ttl_ms, mutation_id)
return 1
