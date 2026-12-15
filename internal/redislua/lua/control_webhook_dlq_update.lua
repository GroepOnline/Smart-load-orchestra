-- control_webhook_dlq_update.lua — durably record one retry for a dead-letter entry.
--
-- KEYS[1] = per-subscription dead-letter hash
-- ARGV[1] = delivery/dead-letter ID
-- ARGV[2] = RFC3339Nano failure time
-- ARGV[3] = last_error
-- ARGV[4] = last_status
-- Returns 1 when an entry was updated, 0 when no updatable entry exists.
-- Attempts are incremented inside the same script so concurrent relay workers
-- cannot overwrite each other's retry count.

local status = tonumber(ARGV[4])
if #KEYS ~= 1 or #ARGV ~= 4 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or ARGV[1] == '' or ARGV[2] == '' or not status or status < 0 or status % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then
  return 0
end
local ok, entry = pcall(cjson.decode, raw)
if not ok or type(entry) ~= 'table' then
  return 0
end

local attempts = tonumber(entry.Attempts)
if not attempts or attempts < 0 then
  attempts = 0
end
entry.Attempts = attempts + 1
entry.LastFailedAt = ARGV[2]
entry.LastError = ARGV[3]
entry.StatusCode = status
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(entry))
return 1
