-- control_webhook_dlq_backfill.lua — durably backfill missing members into a
-- subscription's same-slot DLQ ZSET index and optionally set its readiness
-- marker once all chunks have been indexed.
--
-- KEYS[1] = per-subscription dead-letter hash ("{dlq:<subId>}")
-- KEYS[2] = per-subscription dead-letter ZSET index ("{dlq:<subId>}:idx")
-- KEYS[3] = per-subscription index readiness marker ("{dlq:<subId>}:idx:ready")
-- ARGV[1] = "1" to mark ready if hash is non-empty, "0" for intermediate chunks
-- ARGV[2..N] = alternating delivery ID and index member pairs
-- Returns the number of live entries indexed in this call.

if #KEYS ~= 3 or #ARGV < 1 or ((#ARGV - 1) % 2) ~= 0 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or KEYS[2] ~= (KEYS[1] .. ':idx') or KEYS[3] ~= (KEYS[1] .. ':idx:ready') or (ARGV[1] ~= '0' and ARGV[1] ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local indexed = 0
for i = 2, #ARGV, 2 do
  local id = ARGV[i]
  local member = ARGV[i + 1]
  if id == '' or member == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  if redis.call('HGET', KEYS[1], id) then
    redis.call('ZADD', KEYS[2], 0, member)
    indexed = indexed + 1
  end
end

if ARGV[1] == '1' and redis.call('HLEN', KEYS[1]) > 0 then
  redis.call('HSET', KEYS[3], 'v', '1')
end

return indexed
