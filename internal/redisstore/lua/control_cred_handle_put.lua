-- control_cred_handle_put.lua — Durably persist one sealed credential handle in {tenant:cred}.
--
-- Single slot: KEYS[1] = {tenant:cred}:handles:<attemptID>
-- ARGV[1] = handle_id
-- ARGV[2] = sealed_payload
-- ARGV[3] = ttl_ms (positive integer)
-- Returns 1 or redis.error_reply.
--
-- PEXPIRE NX/GT maintains a monotonic upper-bound GC TTL on the shared attempt
-- hash without expanding acl_control beyond existing commands (no HPEXPIRE).
-- Per-handle expiry is enforced on read via the AEAD-authenticated expires_at
-- timestamp inside sealed_payload.

local handle_id = ARGV[1]
local sealed_payload = ARGV[2]
local ttl_ms = tonumber(ARGV[3])
if not handle_id or handle_id == '' or not sealed_payload or sealed_payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

redis.call('HSET', KEYS[1], handle_id, sealed_payload)
if redis.call('PEXPIRE', KEYS[1], ttl_ms, 'NX') == 0 then
  redis.call('PEXPIRE', KEYS[1], ttl_ms, 'GT')
end
return 1
