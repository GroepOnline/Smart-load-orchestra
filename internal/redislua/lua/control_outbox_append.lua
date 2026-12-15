-- control_outbox_append.lua — append a domain Event into its single-slot {ev:<shard>} outbox.
--
-- Single slot: KEYS[1] and KEYS[2] share {ev:<shard>}.
-- KEYS[1] = {ev:<shard>}:items
-- KEYS[2] = {ev:<shard>}:pending
-- ARGV[1] = event_id
-- ARGV[2] = payload
-- Returns 1 or redis.error_reply.

local id = ARGV[1]
local payload = ARGV[2]
if not id or id == '' or not payload or payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(s, suffix)
  if type(s) ~= 'string' or #s <= #suffix or string.sub(s, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(s, 1, #s - #suffix)
end

local base = strip_suffix(KEYS[2], ':pending')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':items' then
  return redis.error_reply('ERR_BAD_INPUT')
end

redis.call('HSET', KEYS[1], id, payload)
redis.call('ZADD', KEYS[2], 0, id)
return 1
