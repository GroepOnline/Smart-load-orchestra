-- control_exl_acquire.lua — acquire an exclusive deploy lease behind increasing fence tokens.
--
-- Single slot: KEYS[1] and KEYS[2] share {tenant:exl}.
-- KEYS[1] = {tenant:exl}:lease:<key>
-- KEYS[2] = {tenant:exl}:exp
-- ARGV[1] = now_ms
-- ARGV[2] = expires_at_ms
-- ARGV[3] = key
-- ARGV[4] = holder_id
-- ARGV[5] = fence_token (integer >= 1)
-- Returns 1 if created/acquired, 0 if idempotently re-acquired by same holder+fence, or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local exp_ms = tonumber(ARGV[2])
if not exp_ms or exp_ms <= now_ms or exp_ms > 9007199254740991 or exp_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local key = ARGV[3]
local holder_id = ARGV[4]
local fence = tonumber(ARGV[5])
if not key or key == '' or not holder_id or holder_id == '' or not fence or fence < 1 or fence % 1 ~= 0 or fence > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(s, suffix)
  if type(s) ~= 'string' or #s <= #suffix or string.sub(s, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(s, 1, #s - #suffix)
end

local base = strip_suffix(KEYS[2], ':exp')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':lease:' .. key then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HMGET', KEYS[1], 'state', 'holder', 'fence', 'last_fence', 'exp_ms')
local state = cur[1]
local cur_holder = cur[2]
local cur_fence = tonumber(cur[3])
local last_fence = tonumber(cur[4]) or 0
local cur_exp = tonumber(cur[5]) or 0

if state == 'held' and cur_exp > now_ms then
  if cur_holder == holder_id and cur_fence == fence then
    redis.call('HSET', KEYS[1], 'exp_ms', exp_ms, 'updated_ms', now_ms)
    redis.call('ZADD', KEYS[2], exp_ms, key)
    return 0
  end
  if fence <= last_fence then
    return redis.error_reply('ERR_FENCE_MISMATCH')
  end
  return redis.error_reply('ERR_LEASE_HELD')
end

if fence <= last_fence then
  return redis.error_reply('ERR_FENCE_MISMATCH')
end

redis.call('HSET', KEYS[1],
  'key', key,
  'state', 'held',
  'holder', holder_id,
  'fence', fence,
  'last_fence', fence,
  'exp_ms', exp_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], exp_ms, key)
return 1
