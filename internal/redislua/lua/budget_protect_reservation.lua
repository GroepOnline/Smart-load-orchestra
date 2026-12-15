-- budget_protect_reservation.lua — monotonically extend the expiry of a
-- reservation without transferring it to active lease ownership.
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: pending reservation -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled   hash: settled reservation -> actual
-- KEYS[5] = {bud:<bid>}:resv_active_exp zset: active reservation -> lease deadline
-- ARGV[1] = reservation_id
-- ARGV[2] = requested expiry_ms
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
local pending = tonumber(redis.call('ZSCORE', KEYS[3], rid))
if not active and not pending then
  return redis.error_reply('ERR_NO_RESERVATION')
end
if not active and pending <= now then
  return redis.error_reply('ERR_NO_RESERVATION')
end
local effective = math.max(active or pending, expiry)
if effective == (active or pending) then
  -- Anchor an exact replay on this connection for WAITAOF.
  redis.call('HSET', KEYS[2], rid, estimate)
elseif active then
  redis.call('ZADD', KEYS[5], effective, rid)
else
  redis.call('ZADD', KEYS[3], effective, rid)
end
return effective
