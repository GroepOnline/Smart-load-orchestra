-- control_budget_sync.lua — project Budget limit into {bud:<bid>}.
--
-- Single slot: KEYS[1] = {bud:<bid>}
-- ARGV[1] = limit (integer >= 1)
-- ARGV[2] = entity_rev (integer >= 1)
-- Returns 1 when applied, 0 when a newer projection already exists.

local limit = tonumber(ARGV[1])
if not limit or limit < 1 or limit % 1 ~= 0 or limit > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local entity_rev = tonumber(ARGV[2])
if not entity_rev or entity_rev < 1 or entity_rev % 1 ~= 0 or entity_rev > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local current_rev = tonumber(redis.call('HGET', KEYS[1], 'entity_rev')) or 0
if current_rev > entity_rev then
  return 0
end
redis.call('HSET', KEYS[1], 'limit', string.format('%.0f', limit), 'entity_rev', string.format('%.0f', entity_rev))
return 1
