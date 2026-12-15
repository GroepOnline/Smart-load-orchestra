-- ack_budget_action.lua — acknowledge one completion-budget action.
--
-- Single slot: the key shares the {pool:<pid>} hash tag. Losing this ack is
-- safe because the preceding budget settle is idempotent and will be retried.
-- KEYS[1] = {pool:<pid>}:budget_actions  zset: attempt_id -> due_ms
-- ARGV[1] = attempt_id
-- Returns the number of removed members or redis.error_reply.

local aid = ARGV[1]
local tag = type(KEYS[1]) == 'string' and KEYS[1]:match('^%{([^{}]+)%}:budget_actions$')
if not tag or not tag:match('^pool:.+$') or not aid or aid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
return redis.call('ZREM', KEYS[1], aid)
