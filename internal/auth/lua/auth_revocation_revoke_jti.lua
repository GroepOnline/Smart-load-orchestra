-- auth_revocation_revoke_jti.lua — Atomically revokes a jti or sid in {auth}:revocation:*.
-- A JTI revocation never evicts an active subject revocation.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:jtis
-- ARGV[1] = now_ms
-- ARGV[2] = exp_ms
-- ARGV[3] = max_entries
-- ARGV[4] = jti
-- Returns {ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local exp_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
local jti = ARGV[4]

if not now_ms or not exp_ms or not max_entries or not jti or jti == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if exp_ms <= now_ms or max_entries < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function parse_subject_exp(raw)
  if not raw then
    return nil
  end
  local e = string.match(raw, '^(%d+):')
  if not e then
    return nil
  end
  return tonumber(e)
end

local function current_epoch()
  return tonumber(redis.call('GET', KEYS[1])) or 0
end

local raw_prev = redis.call('HGET', KEYS[3], jti)
if raw_prev then
  local prev_exp = tonumber(raw_prev)
  if prev_exp and prev_exp > now_ms then
    if exp_ms > prev_exp then
      redis.call('HSET', KEYS[3], jti, string.format('%.0f', exp_ms))
      local epoch = tonumber(redis.call('INCR', KEYS[1]))
      return { 1, epoch }
    end
    return { 1, current_epoch() }
  else
    redis.call('HDEL', KEYS[3], jti)
  end
end

local total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[3]))
if total >= max_entries then
  local sub_all = redis.call('HGETALL', KEYS[2])
  for i = 1, #sub_all, 2 do
    local k, v = sub_all[i], sub_all[i + 1]
    local e = parse_subject_exp(v)
    if not e or e <= now_ms then
      redis.call('HDEL', KEYS[2], k)
    end
  end

  local jti_all = redis.call('HGETALL', KEYS[3])
  local min_jti_key, min_jti_exp = nil, nil
  for i = 1, #jti_all, 2 do
    local k, v = jti_all[i], jti_all[i + 1]
    local e = tonumber(v)
    if not e or e <= now_ms then
      redis.call('HDEL', KEYS[3], k)
    elseif not min_jti_exp or e < min_jti_exp then
      min_jti_key, min_jti_exp = k, e
    end
  end

  total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[3]))
  if total >= max_entries then
    if not min_jti_exp or exp_ms <= min_jti_exp then
      return { 0, current_epoch() }
    end
    redis.call('HDEL', KEYS[3], min_jti_key)
  end
end

redis.call('HSET', KEYS[3], jti, string.format('%.0f', exp_ms))
local epoch = tonumber(redis.call('INCR', KEYS[1]))
return { 1, epoch }
