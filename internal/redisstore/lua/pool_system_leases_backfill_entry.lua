-- pool_system_leases_backfill_entry.lua — atomically revalidate an active lease's
-- live membership, current score, and current holder system before inserting it
-- into {pool:<pid>}:sys:<sid>:leases.
--
-- Single slot: all keys share the {pool:<pid>} hash tag.
-- KEYS[1] = {pool:<pid>}:leases
-- KEYS[2] = {pool:<pid>}:att:<aid>
-- KEYS[3] = {pool:<pid>}:sys:<sid>:leases
-- ARGV[1] = aid
-- ARGV[2] = expected_sys_id
-- Returns:
--   0 = lease no longer active in KEYS[1] or attempt is in a terminal/reconciling state
--   1 = indexed into KEYS[3] with current live score from KEYS[1]
--   2 = attempt holder system changed concurrently (caller should reload and retry)
--   3 = attempt missing or has empty sys holder (skipped, do not retry)

if #KEYS ~= 3 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local aid = ARGV[1]
local expected_sys = ARGV[2]
if type(aid) ~= 'string' or aid == '' or string.find(aid, '[{}]') ~= nil
  or type(expected_sys) ~= 'string' or expected_sys == '' or string.find(expected_sys, '[{}]') ~= nil then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':leases')
if not base or not base:match('^%{[^{}]+%}$')
  or KEYS[2] ~= base .. ':att:' .. aid
  or KEYS[3] ~= base .. ':sys:' .. expected_sys .. ':leases' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local score = redis.call('ZSCORE', KEYS[1], aid)
if score == false then
  return 0
end

local att = redis.call('HMGET', KEYS[2], 'sys', 'state')
local holder = att[1]
local state = att[2]
if holder == false or holder == '' then
  return 3
end

if state == 'succeeded' or state == 'failed' or state == 'cancelled' or state == 'reconciling' then
  return 0
end

if holder ~= expected_sys then
  return 2
end

redis.call('ZADD', KEYS[3], score, aid)
return 1
