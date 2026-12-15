-- budget_release.lua — idempotently release a held reservation.
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled  hash (not read by this script)
-- KEYS[5] = {bud:<bid>}:resv_active_exp zset for claimed attempts
-- ARGV[1] = resv_id       reservation identifier
-- Returns 1 when a reservation was released, 0 when it did not exist.

local rid = ARGV[1]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local est = tonumber(redis.call('HGET', KEYS[2], rid))
if est == nil then
  local reserved = redis.call('HGET', KEYS[1], 'reserved')
  if reserved then
    redis.call('HSET', KEYS[1], 'reserved', reserved)
  end
  return 0
end

local reserved = tonumber(redis.call('HGET', KEYS[1], 'reserved')) or 0
reserved = reserved - est
if reserved < 0 then
  reserved = 0
end
redis.call('HSET', KEYS[1], 'reserved', string.format('%.0f', reserved))
redis.call('HDEL', KEYS[2], rid)
redis.call('ZREM', KEYS[3], rid)
redis.call('ZREM', KEYS[5], rid)
return 1
