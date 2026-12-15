-- ack_cancellation_action.lua — remove fulfilled cancellation propagation work.
-- KEYS[1] = {pool:<pid>}:cancel_actions zset
-- ARGV[1] = attempt_id
-- Returns 1 when present, 0 when already absent.

local aid = ARGV[1]
if type(KEYS[1]) ~= 'string' or not KEYS[1]:match('^%{[^{}]+%}:cancel_actions$') or not aid or aid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
return redis.call('ZREM', KEYS[1], aid)
