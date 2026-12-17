-- control_cred_handle_del.lua — Durably remove one confirmed revoked handle in {tenant:cred}.
--
-- Single slot: KEYS[1] = {tenant:cred}:handles:<attemptID>
-- ARGV[1] = handle_id
-- Returns the number of fields removed (0 or 1) or redis.error_reply.

local handle_id = ARGV[1]
if not handle_id or handle_id == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

return redis.call('HDEL', KEYS[1], handle_id)
