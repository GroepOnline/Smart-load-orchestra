-- entity_journal_complete.lua — mark one same-kind-slot mutation journal published.
-- KEYS[1] = {tenant:ctl-<kind>}:outbox:items
-- KEYS[2] = {tenant:ctl-<kind>}:outbox:pending
-- KEYS[3] = {tenant:ctl-<kind>}:outbox:expires
-- ARGV[1] = mutation/event id
local mutation_id = ARGV[1]
if not mutation_id or mutation_id == '' then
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
if redis.call('HGET', KEYS[1], mutation_id) == false then
  return 0
end
redis.call('ZREM', KEYS[2], mutation_id)
return 1
