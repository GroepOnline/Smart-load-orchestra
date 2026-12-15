-- budget_extend_reservation.lua — monotonically extend a reservation that is
-- still durably owned in the budget slot. Expiry only makes pending reservations
-- reapable; ownership ends at the atomic release or settlement mutation.
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled   hash: reservation_id -> actual
-- KEYS[5] = {bud:<bid>}:resv_active_exp zset: claimed reservation -> lease deadline
-- ARGV[1] = reservation_id
-- ARGV[2] = new expiry_ms
-- ARGV[3] = now_ms
-- Returns the effective expiry or redis.error_reply.

local rid = ARGV[1]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local expiry = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
if not now or not expiry or expiry <= now or expiry % 1 ~= 0 or expiry > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('HGET', KEYS[4], rid) ~= false then
  return redis.error_reply('ERR_NO_RESERVATION')
end
local estimate = redis.call('HGET', KEYS[2], rid)
if estimate == false then
  return redis.error_reply('ERR_NO_RESERVATION')
end
local active = tonumber(redis.call('ZSCORE', KEYS[5], rid))
local current = active or tonumber(redis.call('ZSCORE', KEYS[3], rid))
if not current then
  return redis.error_reply('ERR_NO_RESERVATION')
end
local effective = math.max(current, expiry)
if active and active == effective then
  -- Anchor an exact replay on this connection for WAITAOF.
  redis.call('HSET', KEYS[2], rid, estimate)
else
  redis.call('ZADD', KEYS[5], effective, rid)
end
-- Pending offers still expire generically until they are claimed. Once the
-- first claim succeeds, the pool fence or terminal completion is the only
-- accounting authority.
redis.call('ZREM', KEYS[3], rid)
return effective
