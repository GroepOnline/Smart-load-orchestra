-- ack_attempt_settlement.lua — acknowledge one completion-settlement intent.
--
-- Single slot: the key shares the {pool:<pid>} hash tag. Losing this ack is
-- safe because the preceding budget settle is idempotent and will be retried.
-- KEYS[1] = {pool:<pid>}:settle  zset: attempt_id -> completion_ms
-- ARGV[1] = attempt_id
-- Returns the number of removed members or redis.error_reply.

local aid = ARGV[1]
if type(KEYS[1]) ~= 'string' or not KEYS[1]:match('^%{[^{}]+%}:settle$') or not aid or aid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
return redis.call('ZREM', KEYS[1], aid)
