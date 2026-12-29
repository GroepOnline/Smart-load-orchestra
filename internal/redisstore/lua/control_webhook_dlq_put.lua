-- control_webhook_dlq_put.lua — durably write one webhook dead-letter entry
-- and maintain its same-slot lexicographic ZSET index and readiness marker.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = delivery/dead-letter ID
-- ARGV[2] = JSON payload
-- ARGV[3] = index member ("YYYY-MM-DDTHH:MM:SS.fffffffffZ|<id>")
-- ARGV[4] = optional max_entries (integer >= 0; 0 disables depth cap)
-- ARGV[5] = optional cutoff_ts ("YYYY-MM-DDTHH:MM:SS.fffffffffZ" or "" to disable age cap)
-- Returns 1 for 3-arg calls, or {1, evicted_count} for 5-arg calls.

if #KEYS ~= 3 or (#ARGV ~= 3 and #ARGV ~= 5) or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') or ARGV[1] == '' or ARGV[2] == '' or ARGV[3] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local has_bounds = #ARGV == 5
local max_entries = 0
local cutoff_ts = ''
if has_bounds then
  max_entries = tonumber(ARGV[4])
  if not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  cutoff_ts = ARGV[5]
  if type(cutoff_ts) ~= 'string' then
    return redis.error_reply('ERR_BAD_INPUT')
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

if not has_bounds then
  return 1
end

local evicted = 0
if cutoff_ts ~= '' then
  local expired = redis.call('ZRANGE', KEYS[2], '-', '(' .. cutoff_ts .. '|', 'BYLEX', 'LIMIT', 0, 256)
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

if max_entries > 0 then
  local total = redis.call('ZCARD', KEYS[2])
  local excess = total - max_entries
  if excess > 0 then
    if excess > 1024 then
      excess = 1024
    end
    local oldest = redis.call('ZRANGE', KEYS[2], 0, excess)
    local to_evict = excess
    for i = 1, #oldest do
      if to_evict <= 0 then
        break
      end
      local m = oldest[i]
      if m ~= ARGV[3] then
        local sep = string.find(m, '|', 1, true)
        redis.call('ZREM', KEYS[2], m)
        if sep ~= nil then
          local old_id = string.sub(m, sep + 1)
          if old_id ~= '' then
            redis.call('HDEL', KEYS[1], old_id)
          end
        end
        evicted = evicted + 1
        to_evict = to_evict - 1
      end
    end
  end
end

if redis.call('HLEN', KEYS[1]) == 0 then
  redis.call('HDEL', KEYS[3], 'v')
end

return { 1, evicted }
