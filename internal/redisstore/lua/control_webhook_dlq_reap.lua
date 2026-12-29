-- control_webhook_dlq_reap.lua — atomically reap expired or excess webhook
-- dead-letter entries from one subscription slot in a bounded batch.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = max_entries (integer >= 0; 0 disables depth cap)
-- ARGV[2] = cutoff_ts ("YYYY-MM-DDTHH:MM:SS.fffffffffZ" or "" to disable age cap)
-- ARGV[3] = limit (integer >= 1)
-- Returns the number of evicted entries.

if #KEYS ~= 3 or #ARGV ~= 3 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local max_entries = tonumber(ARGV[1])
local cutoff_ts = ARGV[2]
local limit = tonumber(ARGV[3])
if not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 or
   type(cutoff_ts) ~= 'string' or
   not limit or limit < 1 or limit > 9007199254740991 or limit % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local evicted = 0

if cutoff_ts ~= '' and evicted < limit then
  local remaining = limit - evicted
  local expired = redis.call('ZRANGE', KEYS[2], '-', '(' .. cutoff_ts .. '|', 'BYLEX', 'LIMIT', 0, remaining)
  for i = 1, #expired do
    local m = expired[i]
    local sep = string.find(m, '|', 1, true)
    redis.call('ZREM', KEYS[2], m)
    if sep ~= nil then
      local old_id = string.sub(m, sep + 1)
      if old_id ~= '' then
        redis.call('HDEL', KEYS[1], old_id)
      end
    end
    evicted = evicted + 1
  end
end

if max_entries > 0 and evicted < limit then
  local total = redis.call('ZCARD', KEYS[2])
  local excess = total - max_entries
  if excess > 0 then
    local remaining = limit - evicted
    if excess > remaining then
      excess = remaining
    end
    local oldest = redis.call('ZRANGE', KEYS[2], 0, excess - 1)
    for i = 1, #oldest do
      local m = oldest[i]
      local sep = string.find(m, '|', 1, true)
      redis.call('ZREM', KEYS[2], m)
      if sep ~= nil then
        local old_id = string.sub(m, sep + 1)
        if old_id ~= '' then
          redis.call('HDEL', KEYS[1], old_id)
        end
      end
      evicted = evicted + 1
    end
  end
end

if redis.call('HLEN', KEYS[1]) == 0 then
  redis.call('HDEL', KEYS[3], 'v')
end

return evicted
