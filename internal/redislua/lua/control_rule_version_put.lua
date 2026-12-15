-- control_rule_version_put.lua — store an immutable rule revision snapshot.
--
-- Single slot: KEYS[1] and KEYS[2] share {tenant:ctl-rule-ver:<ruleID>}.
-- KEYS[1] = {tenant:ctl-rule-ver:<ruleID>}:v:<rev>
-- KEYS[2] = {tenant:ctl-rule-ver:<ruleID>}:idx
-- ARGV[1] = now_ms
-- ARGV[2] = rev (integer >= 1)
-- ARGV[3] = payload
-- Returns 1 or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local rev = tonumber(ARGV[2])
local payload = ARGV[3]
if not rev or rev < 1 or rev % 1 ~= 0 or rev > 9007199254740991 or not payload or payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':v:' .. tostring(rev) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local existing_rev = redis.call('HGET', KEYS[1], 'rev')
if existing_rev then
  if tonumber(existing_rev) == rev and redis.call('HGET', KEYS[1], 'payload') == payload then
    return 1
  end
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

redis.call('HSET', KEYS[1],
  'rev', rev,
  'payload', payload,
  'recorded_ms', now_ms)
redis.call('ZADD', KEYS[2], rev, tostring(rev))
return 1
