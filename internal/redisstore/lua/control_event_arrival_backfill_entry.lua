-- control_event_arrival_backfill_entry.lua — idempotently backfill one
-- pre-existing KindEvent entity into the same-slot monotonic arrival sequence
-- index if the event hash still exists and is not yet indexed.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx:arrival
-- KEYS[3] = {tenant:ctl-event}:arrival:meta
-- ARGV[1] = id
-- Returns 1 if indexed, 0 if missing or already indexed.

if #KEYS ~= 3 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
if type(id) ~= 'string' or id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':ent:' .. id)
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end
if KEYS[2] ~= base .. ':idx:arrival' or KEYS[3] ~= base .. ':arrival:meta' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) ~= 1 then
  return 0
end

if redis.call('ZSCORE', KEYS[2], id) ~= false then
  return 0
end

local seq = redis.call('HINCRBY', KEYS[3], 'seq', 1)
redis.call('ZADD', KEYS[2], seq, id)
return 1
