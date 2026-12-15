-- control_exl_release.lua — release a held exclusive deploy lease under its fence.
--
-- Single slot: KEYS[1] and KEYS[2] share {tenant:exl}.
-- KEYS[1] = {tenant:exl}:lease:<key>
-- KEYS[2] = {tenant:exl}:exp
-- ARGV[1] = now_ms
-- ARGV[2] = key
-- ARGV[3] = holder_id
-- ARGV[4] = fence_token
-- Returns 1 or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local key = ARGV[2]
local holder_id = ARGV[3]
local fence = tonumber(ARGV[4])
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

local cur = redis.call('HMGET', KEYS[1], 'state', 'holder', 'fence', 'exp_ms')
local state = cur[1]
if state ~= 'held' then
  return redis.error_reply('ERR_NO_LEASE')
end
local cur_holder = cur[2]
local cur_fence = tonumber(cur[3])
local cur_exp = tonumber(cur[4]) or 0
if cur_fence ~= fence then
  return redis.error_reply('ERR_FENCE_MISMATCH')
end
if cur_holder ~= holder_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end
if now_ms >= cur_exp then
  return redis.error_reply('ERR_LEASE_EXPIRED')
end

redis.call('HSET', KEYS[1], 'state', 'released', 'updated_ms', now_ms)
redis.call('HDEL', KEYS[1], 'holder', 'exp_ms')
redis.call('ZREM', KEYS[2], key)
return 1
