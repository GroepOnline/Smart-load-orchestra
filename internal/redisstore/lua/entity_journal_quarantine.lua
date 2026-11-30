-- entity_journal_quarantine.lua — remove one malformed mutation journal from the pending prefix.
-- KEYS[1] = {tenant:ctl-<kind>}:outbox:items
-- KEYS[2] = {tenant:ctl-<kind>}:outbox:pending
-- KEYS[3] = {tenant:ctl-<kind>}:outbox:expires
-- KEYS[4] = {tenant:ctl-<kind>}:outbox:quarantine
-- ARGV[1] = mutation id
-- ARGV[2] = now_ms
local mutation_id = ARGV[1]
local now_ms = tonumber(ARGV[2])
if not mutation_id or mutation_id == '' or not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':outbox:items')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] ~= base .. ':outbox:pending' or KEYS[3] ~= base .. ':outbox:expires' or KEYS[4] ~= base .. ':outbox:quarantine' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if redis.call('HGET', KEYS[1], mutation_id) == false then
  return 0
end
redis.call('ZREM', KEYS[2], mutation_id)
redis.call('ZADD', KEYS[4], now_ms, mutation_id)
return 1
