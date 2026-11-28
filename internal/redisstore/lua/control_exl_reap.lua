-- control_exl_reap.lua — expire exclusive deploy leases past expires_at_ms.
--
-- Single slot: every key shares {tenant:exl}.
-- KEYS[1]     = {tenant:exl}:exp
-- KEYS[1 + i] = {tenant:exl}:lease:<key_i>
-- ARGV[1]     = now_ms
-- ARGV[1 + i] = key_i
-- Returns integer count of reaped leases.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(s, suffix)
  if type(s) ~= 'string' or #s <= #suffix or string.sub(s, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(s, 1, #s - #suffix)
end

local n = #KEYS - 1
if n < 0 or #ARGV ~= n + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':exp')
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end
for i = 1, n do
  local k = ARGV[i + 1]
  if not k or k == '' or string.find(k, '[{}]') ~= nil or KEYS[i + 1] ~= base .. ':lease:' .. k then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local reaped = 0
for i = 1, n do
  local k = ARGV[i + 1]
  local exp = tonumber(redis.call('ZSCORE', KEYS[1], k))
  if exp and exp <= now_ms then
    local cur = redis.call('HMGET', KEYS[i + 1], 'state', 'exp_ms')
    if cur[1] == 'held' and (tonumber(cur[2]) or 0) <= now_ms then
      redis.call('HSET', KEYS[i + 1], 'state', 'expired', 'updated_ms', now_ms)
      redis.call('HDEL', KEYS[i + 1], 'holder', 'exp_ms')
      reaped = reaped + 1
    end
    redis.call('ZREM', KEYS[1], k)
  end
end
return reaped
