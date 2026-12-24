-- control_webhook_dlq_delete.lua — durably delete one webhook dead-letter entry,
-- remove its member from the same-slot lexicographic ZSET index, and clear the
-- readiness marker when the hash becomes empty.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = delivery/dead-letter ID
-- Returns the number of deleted fields.

if #KEYS ~= 3 or #ARGV ~= 1 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') or ARGV[1] == '' then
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

local prev = redis.call('HGET', KEYS[1], ARGV[1])
if prev then
  local ok, entry = pcall(cjson.decode, prev)
  if ok and type(entry) == 'table' then
    local prev_ts = normalize_utc_ts(entry.FirstFailedAt)
    if prev_ts then
      redis.call('ZREM', KEYS[2], prev_ts .. '|' .. ARGV[1])
    end
  end
end

local deleted = redis.call('HDEL', KEYS[1], ARGV[1])
if redis.call('HLEN', KEYS[1]) == 0 then
  redis.call('HDEL', KEYS[3], 'v')
end
return deleted
