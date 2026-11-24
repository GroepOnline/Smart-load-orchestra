-- reap_expired_reservations.lua — release reservations past their expiry.
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- ARGV[1] = now_ms
-- Returns the number of reservations released.

local now_ms = tonumber(ARGV[1])

local expired = redis.call('ZRANGEBYSCORE', KEYS[3], 0, now_ms)
local reaped = 0
for _, rid in ipairs(expired) do
  local est = tonumber(redis.call('HGET', KEYS[2], rid))
  if est ~= nil then
    local reserved = tonumber(redis.call('HGET', KEYS[1], 'reserved')) or 0
    reserved = reserved - est
    if reserved < 0 then
      reserved = 0
    end
    redis.call('HSET', KEYS[1], 'reserved', reserved)
    redis.call('HDEL', KEYS[2], rid)
    reaped = reaped + 1
  end
  redis.call('ZREM', KEYS[3], rid)
end
return reaped
