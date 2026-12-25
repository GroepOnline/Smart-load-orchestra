-- control_webhook_dlq_put.lua — durably write one webhook dead-letter entry
-- and maintain its same-slot lexicographic ZSET index and readiness marker.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = delivery/dead-letter ID
-- ARGV[2] = JSON payload
-- ARGV[3] = index member ("YYYY-MM-DDTHH:MM:SS.fffffffffZ|<id>")
-- Returns 1 after the write.

if #KEYS ~= 3 or #ARGV ~= 3 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') or ARGV[1] == '' or ARGV[2] == '' or ARGV[3] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function normalize_utc_ts(ts)
  if type(ts) ~= 'string' then
    return nil
  end
  local base, frac = ts:match('^(%d%d%d%d%-%d%d%-%d%dT%d%d:%d%d:%d%d)%.?(%d*)Z$')
  if not base then
    return nil
  end
  if #frac > 9 then
    frac = frac:sub(1, 9)
  elseif #frac < 9 then
    frac = frac .. string.rep('0', 9 - #frac)
  end
  return base .. '.' .. frac .. 'Z'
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
return 1
