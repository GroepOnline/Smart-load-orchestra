-- control_job_save_journal.lua — revision-checked Job CAS, admission counter move, and same-slot mutation journal.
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
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = if_match
-- ARGV[4] = payload
-- ARGV[5] = tenant_id
-- ARGV[6] = old admission class: queued|active|none
-- ARGV[7] = new admission class: queued|active|none
-- ARGV[8] = mutation/event id
-- ARGV[9] = journal payload
-- ARGV[10] = journal ttl ms
-- ARGV[11] = expected incarnation generation (empty = legacy unchecked)
-- ARGV[12] = concurrency guard enabled: 1 or empty
-- Returns next_rev or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local id = ARGV[2]
local if_match = tonumber(ARGV[3])
local payload = ARGV[4]
local tenant = ARGV[5]
local old_class = ARGV[6]
local new_class = ARGV[7]
local mutation_id = ARGV[8]
local journal = ARGV[9]
local ttl_ms = tonumber(ARGV[10])
local expected_generation = ARGV[11]
local concurrency_enabled = ARGV[12]
local function valid_class(v)
  return v == 'queued' or v == 'active' or v == 'none'
end
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not id or id == '' or not payload or payload == '' or not tenant or tenant == '' or
  not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 or
  not valid_class(old_class) or not valid_class(new_class) or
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

local next_rev = if_match + 1
redis.call('HSET', KEYS[1],
  'rev', next_rev,
  'payload', payload,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)

local tenant_key = cjson.encode(tenant)
local member_key = tenant_key .. ':' .. id
if old_class ~= 'none' and old_class ~= new_class then
  local cur_count = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':' .. old_class)) or 0
  if cur_count > 0 then
    redis.call('HSET', KEYS[3], tenant_key .. ':' .. old_class, string.format('%.0f', cur_count - 1))
  end
end
if new_class ~= 'none' and old_class ~= new_class then
  redis.call('HINCRBY', KEYS[3], tenant_key .. ':' .. new_class, 1)
end
if new_class == 'none' then
  redis.call('HDEL', KEYS[4], member_key)
  if concurrency_enabled == '1' and redis.call('HGET', KEYS[9], 'holder') == id then
    redis.call('DEL', KEYS[9])
  end
else
  redis.call('HSET', KEYS[4], member_key, new_class)
end
local seq = redis.call('HINCRBY', KEYS[8], 'seq', 1)
redis.call('HSET', KEYS[5], mutation_id, journal)
redis.call('ZADD', KEYS[6], seq, mutation_id)
redis.call('ZADD', KEYS[7], now_ms + ttl_ms, mutation_id)
return next_rev
