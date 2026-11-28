-- control_idem_abort.lua — release an inflight Idempotency-Key lock on validation/precondition error.
--
-- Single slot: KEYS[1] = {tenant:<tid>}:idem:<hash>
-- ARGV[1] = req_hash
-- Returns 1 if deleted, 0 otherwise.

local req_hash = ARGV[1]
if not req_hash or req_hash == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HMGET', KEYS[1], 'state', 'req_hash')
if cur[1] == 'IN_PROGRESS' and cur[2] == req_hash then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
