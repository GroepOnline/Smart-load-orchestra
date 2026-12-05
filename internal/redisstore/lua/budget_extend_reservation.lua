-- budget_extend_reservation.lua — monotonically extend a live reservation expiry.
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled   hash: reservation_id -> actual
-- ARGV[1] = reservation_id
-- ARGV[2] = new expiry_ms
-- Returns the effective expiry or redis.error_reply.

local rid = ARGV[1]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local expiry = tonumber(ARGV[2])
if not expiry or expiry < 1 or expiry % 1 ~= 0 or expiry > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('HGET', KEYS[4], rid) ~= false then
  return redis.error_reply('ERR_NO_RESERVATION')
end
if redis.call('HGET', KEYS[2], rid) == false then
  return redis.error_reply('ERR_NO_RESERVATION')
end
local current = tonumber(redis.call('ZSCORE', KEYS[3], rid))
if current and current >= expiry then
  return current
end
redis.call('ZADD', KEYS[3], expiry, rid)
return expiry
