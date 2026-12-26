-- cleanup_cancellation_placeholder.lua — atomically remove a stateless legacy
-- cancellation placeholder hash and acknowledge its cancel_actions entry.
--
-- If a concurrent OfferAttempt created a real stateful attempt in the meantime,
-- this script leaves both the attempt hash and cancel_actions intact and returns 0
-- so the caller can reconcile the real attempt on the next pass.
-- KEYS[1] = {pool:<pid>}:cancel_actions zset
-- KEYS[2] = {pool:<pid>}:att:<aid> hash
-- ARGV[1] = attempt_id
-- Returns 1 when cleaned/acked (attempt has no state), 0 when a stateful attempt exists.

if #KEYS ~= 2 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local aid = ARGV[1]
local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':cancel_actions')
if not base or not base:match('^%{[^{}]+%}$') or aid == '' or KEYS[2] ~= base .. ':att:' .. aid then
  return redis.error_reply('ERR_BAD_INPUT')
end
if redis.call('HGET', KEYS[2], 'state') ~= false then
  return 0
end
redis.call('DEL', KEYS[2])
redis.call('ZREM', KEYS[1], aid)
return 1
