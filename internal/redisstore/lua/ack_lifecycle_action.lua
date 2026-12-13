-- ack_lifecycle_action.lua — acknowledge one active lifecycle projection only
-- when the pooled attempt is still in the exact lifecycle state that was read.
-- This closes the race where a stale offered/claimed/running read deletes a
-- newer claim/start/completion/lease-loss obligation for the same attempt.
--
-- Single slot: both keys share the {pool:<pid>} hash tag.
-- KEYS[1] = {pool:<pid>}:budget_actions zset: attempt_id -> reconciliation due_ms
-- KEYS[2] = {pool:<pid>}:att:<aid> hash: current runtime state
-- ARGV[1] = attempt_id
-- ARGV[2] = observed active lifecycle state
-- Returns 1 when the obligation was removed, 0 when it is absent or newer.

local aid = ARGV[1]
local observed = ARGV[2]
if observed ~= 'offered' and observed ~= 'claimed' and observed ~= 'running' and observed ~= 'reconciling' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':budget_actions')
if not base or not base:match('^%{[^{}]+%}$') or aid == '' or KEYS[2] ~= base .. ':att:' .. aid then
  return redis.error_reply('ERR_BAD_INPUT')
end

if not redis.call('ZSCORE', KEYS[1], aid) then
  return 0
end
if redis.call('HGET', KEYS[2], 'state') ~= observed then
  return 0
end
redis.call('ZREM', KEYS[1], aid)
return 1
