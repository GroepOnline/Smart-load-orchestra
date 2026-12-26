-- cleanup_cancellation_placeholder.lua — atomically delete a stateless
-- cancellation placeholder hash and remove its cancel_actions entry only when
-- no live attempt state exists on the key.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:ctr             hash: slot/key-shape validation
-- KEYS[2] = {pool:<pid>}:att:<aid>       hash: placeholder (must have no 'state')
-- KEYS[3] = {pool:<pid>}:cancel_actions  zset: attempt_id -> due_ms
-- ARGV[1] = attempt_id
-- Returns 1 when cleaned up, 0 when a real attempt exists on KEYS[2].

if #KEYS ~= 3 or #ARGV ~= 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local aid = ARGV[1]

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':ctr')
if not base or not base:match('^%{[^{}]+%}$') or aid == ''
  or KEYS[2] ~= base .. ':att:' .. aid or KEYS[3] ~= base .. ':cancel_actions' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('HGET', KEYS[2], 'state') ~= false then
  return 0
end
redis.call('DEL', KEYS[2])
redis.call('ZREM', KEYS[3], aid)
return 1
