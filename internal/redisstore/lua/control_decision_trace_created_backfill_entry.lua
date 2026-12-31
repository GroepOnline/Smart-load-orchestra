-- control_decision_trace_created_backfill_entry.lua — idempotently backfill one
-- pre-existing KindDecisionTrace entity into the same-slot creation-time sorted
-- set index if the entity hash still exists and is not yet indexed.
--
-- Single slot: all KEYS share the same {tenant:ctl-decision-trace} hash tag.
-- KEYS[1] = {tenant:ctl-decision-trace}:ent:<id>
-- KEYS[2] = {tenant:ctl-decision-trace}:idx:created
-- ARGV[1] = id
-- Returns 1 if indexed, 0 if missing, malformed, or already indexed.

if #KEYS ~= 2 or #ARGV ~= 1 then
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
if KEYS[2] ~= base .. ':idx:created' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local created_raw = redis.call('HGET', KEYS[1], 'created_ms')
if created_raw == false then
  return 0
end

local created_ms = tonumber(created_raw)
if not created_ms or math.abs(created_ms) > 9007199254740991 or created_ms % 1 ~= 0 then
  return 0
end

if redis.call('ZSCORE', KEYS[2], id) ~= false then
  return 0
end

redis.call('ZADD', KEYS[2], created_ms, id)
return 1
