-- retry_cancellation_action.lua — defer one cancellation propagation retry.
--
-- Single slot: the key shares the {pool:<pid>} hash tag. XX-style conditional
-- requeueing matters because terminal cancellation evidence may have removed
-- the obligation after the maintenance pass read it.
-- KEYS[1] = {pool:<pid>}:cancel_actions  zset: attempt_id -> due_ms
-- ARGV[1] = attempt_id
-- ARGV[2] = retry_at_ms
-- Returns 1 when an existing intent was deferred, 0 when it no longer exists.

local aid = ARGV[1]
local retry_at_ms = tonumber(ARGV[2])
if type(KEYS[1]) ~= 'string' or not KEYS[1]:match('^%{[^{}]+%}:cancel_actions$') or not aid or aid == ''
  or not retry_at_ms or retry_at_ms < 0 or retry_at_ms > 9007199254740991 or retry_at_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not redis.call('ZSCORE', KEYS[1], aid) then
  return 0
end
redis.call('ZADD', KEYS[1], retry_at_ms, aid)
return 1
