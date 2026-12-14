-- control_webhook_dlq_delete.lua — durably delete one webhook dead-letter entry.
--
-- KEYS[1] = per-subscription dead-letter hash
-- ARGV[1] = delivery/dead-letter ID
-- Returns the number of deleted fields.

if #KEYS ~= 1 or #ARGV ~= 1 or not KEYS[1]:match('^%{dlq:[^{}]+%}$') or ARGV[1] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

return redis.call('HDEL', KEYS[1], ARGV[1])
