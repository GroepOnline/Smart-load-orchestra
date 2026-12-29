-- control_webhook_dlq_reap.lua — atomically reap expired or excess oldest
-- webhook dead-letter entries from {dlq:<subId>} and {dlq:<subId>}:idx in a
-- bounded batch, clearing {dlq:<subId>}:idx:ready when the hash becomes empty.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = max_entries (integer >= 0; 0 disables count cap)
-- ARGV[2] = cutoff_member ("YYYY-MM-DDTHH:MM:SS.fffffffffZ|" or "" to disable age cap)
-- ARGV[3] = batch_size (integer >= 1)
-- Returns the number of evicted entries or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 3 or
  not KEYS[1]:match('^%{dlq:[^{}]+%}$') or
  KEYS[2] ~= (KEYS[1] .. ':idx') or
  KEYS[3] ~= (KEYS[1] .. ':idx:ready') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local max_entries = tonumber(ARGV[1])
local cutoff_member = ARGV[2]
local batch_size = tonumber(ARGV[3])
if not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 or
  type(cutoff_member) ~= 'string' or
  not batch_size or batch_size < 1 or batch_size > 9007199254740991 or batch_size % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local evicted = 0

if cutoff_member ~= '' then
  local expired = redis.call('ZRANGEBYLEX', KEYS[2], '-', '(' .. cutoff_member, 'LIMIT', 0, batch_size)
  for _, m in ipairs(expired) do
    redis.call('ZREM', KEYS[2], m)
    local sep = string.find(m, '|', 1, true)
    if sep and sep < #m then
      redis.call('HDEL', KEYS[1], string.sub(m, sep + 1))
    end
    evicted = evicted + 1
  end
end

local remaining = batch_size - evicted
if max_entries > 0 and remaining > 0 then
  local zlen = redis.call('ZCARD', KEYS[2])
  if zlen > max_entries then
    local excess = zlen - max_entries
    if excess > remaining then
      excess = remaining
    end
    local oldest = redis.call('ZRANGE', KEYS[2], 0, excess - 1)
    for _, m in ipairs(oldest) do
      redis.call('ZREM', KEYS[2], m)
      local sep = string.find(m, '|', 1, true)
      if sep and sep < #m then
        redis.call('HDEL', KEYS[1], string.sub(m, sep + 1))
      end
      evicted = evicted + 1
    end
  end
end

if evicted > 0 and redis.call('HLEN', KEYS[1]) == 0 then
  redis.call('HDEL', KEYS[3], 'v')
end

return evicted
