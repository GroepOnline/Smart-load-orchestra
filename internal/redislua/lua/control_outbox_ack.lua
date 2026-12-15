-- control_outbox_ack.lua — acknowledge and remove outbox events within one {ev:<shard>} slot.
--
-- Single slot: KEYS[1] and KEYS[2] share {ev:<shard>}.
-- KEYS[1] = {ev:<shard>}:items
-- KEYS[2] = {ev:<shard>}:pending
-- ARGV[1..n] = event_id_i
-- Returns count of pending entries removed.

if #ARGV < 1 then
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

local acked = 0
for i = 1, #ARGV do
  local id = ARGV[i]
  if not id or id == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  acked = acked + redis.call('ZREM', KEYS[2], id)
  redis.call('HDEL', KEYS[1], id)
end
return acked
