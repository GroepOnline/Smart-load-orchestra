-- enqueue_budget_action.lua — publish one durable pool reconciliation action.
--
-- Single slot: the key shares the {pool:<pid>} hash tag. Re-enqueueing an
-- existing member only moves its due time earlier; acknowledgement remains the
-- sole delete operation.
-- KEYS[1] = {pool:<pid>}:budget_actions  zset: attempt_id -> due_ms
-- ARGV[1] = attempt_id
-- ARGV[2] = due_ms
-- Returns 1 after the intent is durable or redis.error_reply.

local aid = ARGV[1]
local due_ms = tonumber(ARGV[2])
if type(KEYS[1]) ~= 'string' or not KEYS[1]:match('^%{[^{}]+%}:budget_actions$') or not aid or aid == ''
  or not due_ms or due_ms < 0 or due_ms > 9007199254740991 or due_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local current = tonumber(redis.call('ZSCORE', KEYS[1], aid))
if not current or due_ms < current then
  redis.call('ZADD', KEYS[1], due_ms, aid)
end
return 1
