-- entity_journal_reap.lua — delete expired same-kind-slot mutation journals.
-- KEYS[1] = {tenant:ctl-<kind>}:outbox:items
-- KEYS[2] = {tenant:ctl-<kind>}:outbox:pending
-- KEYS[3] = {tenant:ctl-<kind>}:outbox:expires
-- ARGV[1] = now_ms
-- ARGV[2] = limit
local now_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or not limit or limit < 1 or limit % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':outbox:items')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] ~= base .. ':outbox:pending' or KEYS[3] ~= base .. ':outbox:expires' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ids = redis.call('ZRANGEBYSCORE', KEYS[3], 0, now_ms, 'LIMIT', 0, limit)
local reaped = 0
for _, mutation_id in ipairs(ids) do
  -- A pending journal is an unacknowledged post-commit event. Deleting it would
  -- permanently lose the event after an outage longer than the journal TTL.
  if not redis.call('ZSCORE', KEYS[2], mutation_id) then
    redis.call('HDEL', KEYS[1], mutation_id)
    redis.call('ZREM', KEYS[2], mutation_id)
    redis.call('ZREM', KEYS[3], mutation_id)
    reaped = reaped + 1
  end
end
return reaped
