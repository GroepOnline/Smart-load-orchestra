-- control_event_index_backfill_entry.lua — idempotently backfill one
-- pre-existing KindEvent entity into its same-slot type and job_id secondary
-- indexes if the event hash still exists.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:ent:<id>
-- KEYS[2] = {tenant:ctl-event}:idx:type:<sha256> or {tenant:ctl-event}:idx:type:none
-- KEYS[3] = {tenant:ctl-event}:idx:job:<sha256> or {tenant:ctl-event}:idx:job:none
-- ARGV[1] = id
-- Returns [type_indexed, job_indexed] (each 0 or 1).

if #KEYS ~= 3 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
if type(id) ~= 'string' or id == '' then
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

local base = strip_suffix(KEYS[1], ':ent:' .. id)
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not has_prefix(KEYS[2], base .. ':idx:type:') or not has_prefix(KEYS[3], base .. ':idx:job:') then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) ~= 1 then
  return { 0, 0 }
end

local type_indexed = 0
if KEYS[2] ~= base .. ':idx:type:none' then
  redis.call('ZADD', KEYS[2], 0, id)
  type_indexed = 1
end

local job_indexed = 0
if KEYS[3] ~= base .. ':idx:job:none' then
  redis.call('ZADD', KEYS[3], 0, id)
  job_indexed = 1
end

return { type_indexed, job_indexed }
