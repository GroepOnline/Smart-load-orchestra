-- control_job_index_backfill_entry.lua — atomically recheck a Job entity's
-- live state before backfilling its same-slot secondary indexes.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx:pr:<sha256> (or :idx:pr:none when unused)
-- KEYS[3] = {tenant:ctl-job}:idx:dedupe:<sha256> (or :idx:dedupe:none when unused)
-- KEYS[4] = {tenant:ctl-job}:idx:conc_queued
-- ARGV[1] = job_id
-- ARGV[2] = concurrency group member (<repository_id>:<lower(group)>) or empty
-- Returns a 3-element array [pr_indexed, dedupe_indexed, conc_indexed] (0 or 1 each) or redis.error_reply.

if #KEYS ~= 4 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local job_id = ARGV[1]
local conc_group_member = ARGV[2]
if type(job_id) ~= 'string' or job_id == '' or type(conc_group_member) ~= 'string' then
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

local base = strip_suffix(KEYS[4], ':idx:conc_queued')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. job_id or
  not valid_sha256_or_none(KEYS[2], base .. ':idx:pr:') or
  not valid_sha256_or_none(KEYS[3], base .. ':idx:dedupe:') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return { 0, 0, 0 }
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= job_id then
  return redis.error_reply('ERR_BAD_INPUT')
end

local state = decoded.state
local nonterminal = state == 'queued' or state == 'dispatching' or
  state == 'running' or state == 'reconciling'
if not nonterminal then
  return { 0, 0, 0 }
end

local pr_indexed = 0
local dedupe_indexed = 0
local conc_indexed = 0

if KEYS[2] ~= base .. ':idx:pr:none' then
  redis.call('ZADD', KEYS[2], 0, job_id)
  pr_indexed = 1
end

if state == 'queued' then
  if KEYS[3] ~= base .. ':idx:dedupe:none' then
    redis.call('ZADD', KEYS[3], 0, job_id)
    dedupe_indexed = 1
  end
  if conc_group_member ~= '' then
    redis.call('ZADD', KEYS[4], 0, conc_group_member)
    conc_indexed = 1
  end
end

return { pr_indexed, dedupe_indexed, conc_indexed }
