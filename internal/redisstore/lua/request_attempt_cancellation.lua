-- request_attempt_cancellation.lua — publish a durable cancellation request in the pool slot.
--
-- The control plane writes pending evidence before committing the canonical
-- Job cancellation, then promotes it to runner-visible active evidence only
-- after that commit (or during canonical lifecycle recovery). Keeping both
-- phases in the attempt hash lets claim, renewal and completion arbitration
-- read active evidence in the same single-slot runtime projection instead of
-- inventing a cross-plane transaction.
-- KEYS[1] = pool ctr hash, used for exact slot/key-shape validation
-- KEYS[2] = pool attempt hash
-- KEYS[3] = pool cancel_actions zset
-- ARGV[1] = now_ms caller-injected deterministic clock
-- ARGV[2] = attempt_id
-- ARGV[3] = job_id exact ownership evidence
-- ARGV[4] = mode: "pending" before canonical commit or "active" after it
-- ARGV[5] = placeholder_ttl_ms bounded TTL for stateless placeholder hashes
-- Returns the runtime state, "missing" when the offer does not exist yet, or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local aid = ARGV[2]
local job_id = ARGV[3]
local mode = ARGV[4]
local placeholder_ttl_ms = tonumber(ARGV[5])
if mode ~= 'pending' and mode ~= 'active' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if not placeholder_ttl_ms or placeholder_ttl_ms < 1 or placeholder_ttl_ms > 9007199254740991 or placeholder_ttl_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':ctr')
if not base or not base:match('^%{[^{}]+%}$') or aid == '' or job_id == ''
  or KEYS[2] ~= base .. ':att:' .. aid or KEYS[3] ~= base .. ':cancel_actions' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local att = redis.call('HMGET', KEYS[2], 'state', 'job', 'cancel_requested', 'cancel_pending', 'pending_ms')
local state = att[1]
if state == false then
  if att[2] ~= false and att[2] ~= job_id then
    return redis.error_reply('ERR_ATTEMPT_CONFLICT')
  end
  local dirty = false
  if mode == 'active' then
    if att[3] ~= '1' then
      redis.call('HSET', KEYS[2], 'job', job_id, 'cancel_requested', '1')
      redis.call('HDEL', KEYS[2], 'cancel_pending')
      dirty = true
    end
  elseif att[3] ~= '1' and att[4] ~= '1' then
    redis.call('HSET', KEYS[2], 'job', job_id, 'cancel_pending', '1')
    dirty = true
  end
  if dirty then
    if att[5] == false then
      redis.call('HSET', KEYS[2], 'pending_ms', string.format('%.0f', now_ms))
    end
    redis.call('PEXPIRE', KEYS[2], placeholder_ttl_ms)
    redis.call('ZADD', KEYS[3], now_ms, aid)
  end
  return 'missing'
end
if att[2] ~= job_id then
  return redis.error_reply('ERR_ATTEMPT_CONFLICT')
end
if state == 'succeeded' or state == 'failed' or state == 'cancelled' then
  return state
end
if state ~= 'offered' and state ~= 'claimed' and state ~= 'running' and state ~= 'reconciling' then
  return redis.error_reply('ERR_ATTEMPT_STATE')
end

local dirty = false
if mode == 'active' then
  if att[3] ~= '1' then
    redis.call('HSET', KEYS[2], 'cancel_requested', '1')
    redis.call('HDEL', KEYS[2], 'cancel_pending')
    redis.call('HINCRBY', KEYS[2], 'revision', 1)
    dirty = true
  end
elseif att[3] ~= '1' and att[4] ~= '1' then
  redis.call('HSET', KEYS[2], 'cancel_pending', '1')
  dirty = true
end
-- A repeated no-op activation must not overwrite a deliberately deferred
-- cancellation obligation; only new evidence needs immediate reconciliation.
if dirty then
  redis.call('ZADD', KEYS[3], now_ms, aid)
end
return state
