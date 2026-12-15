-- control_webhook_dlq_put.lua — durably write one webhook dead-letter entry.
--
-- KEYS[1] = per-subscription dead-letter hash
-- ARGV[1] = delivery/dead-letter ID
-- ARGV[2] = JSON payload
-- Returns 1 after the write.

if #KEYS ~= 1 or #ARGV ~= 2 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or ARGV[1] == '' or ARGV[2] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
