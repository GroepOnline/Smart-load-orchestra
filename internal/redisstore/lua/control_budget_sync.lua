-- control_budget_sync.lua — project Budget limit into {bud:<bid>}.
--
-- Single slot: KEYS[1] = {bud:<bid>}
-- ARGV[1] = limit (integer >= 1)
-- Returns 1 or redis.error_reply.

local limit = tonumber(ARGV[1])
if not limit or limit < 1 or limit % 1 ~= 0 or limit > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
redis.call('HSET', KEYS[1], 'limit', string.format('%.0f', limit))
return 1
