-- control_webhook_dlq_put.lua — durably write one webhook dead-letter entry,
-- maintain its same-slot lexicographic ZSET index and readiness marker, and
-- optionally enforce per-subscription max depth and max age atomically.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = delivery/dead-letter ID
-- ARGV[2] = JSON payload
-- ARGV[3] = index member ("YYYY-MM-DDTHH:MM:SS.fffffffffZ|<id>")
-- ARGV[4] = optional max_entries (integer >= 0; 0 disables count cap)
-- ARGV[5] = optional cutoff_member ("YYYY-MM-DDTHH:MM:SS.fffffffffZ|" or "" to disable age cap)
-- Returns 1 for 3-arg calls, or the number of evicted entries for 5-arg calls.

if #KEYS ~= 3 or (#ARGV ~= 3 and #ARGV ~= 5) or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') or ARGV[1] == '' or ARGV[2] == '' or ARGV[3] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local bounded = #ARGV == 5
local max_entries = 0
local cutoff_member = ''
if bounded then
  max_entries = tonumber(ARGV[4])
  cutoff_member = ARGV[5]
  if not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 or type(cutoff_member) ~= 'string' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local evicted = 0
if bounded and cutoff_member ~= '' then
  local expired = redis.call('ZRANGEBYLEX', KEYS[2], '-', '(' .. cutoff_member, 'LIMIT', 0, 256)
  for _, m in ipairs(expired) do
    redis.call('ZREM', KEYS[2], m)
    local sep = string.find(m, '|', 1, true)
    if sep and sep < #m then
      redis.call('HDEL', KEYS[1], string.sub(m, sep + 1))
    end
    evicted = evicted + 1
  end
end

local was_empty = redis.call('HLEN', KEYS[1]) == 0

local prev = redis.call('HGET', KEYS[1], ARGV[1])
if prev then
  local ok, entry = pcall(cjson.decode, prev)
  if ok and type(entry) == 'table' then
    local prev_ts = normalize_utc_ts(entry.FirstFailedAt)
    if prev_ts then
      local prev_member = prev_ts .. '|' .. ARGV[1]
      if prev_member ~= ARGV[3] then
        redis.call('ZREM', KEYS[2], prev_member)
      end
    end
  end
end

redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[2], 0, ARGV[3])
if was_empty then
  redis.call('HSET', KEYS[3], 'v', '1')
end

if bounded and max_entries > 0 then
  local zlen = redis.call('ZCARD', KEYS[2])
  if zlen > max_entries then
    local excess = zlen - max_entries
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

if bounded then
  return evicted
end
return 1
