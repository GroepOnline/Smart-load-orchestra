-- auth_revocation_revoke_subject.lua — Atomically revokes a subject in {auth}:revocation:*.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:resumed
--   KEYS[4] = {auth}:revocation:jtis
-- ARGV[1] = now_ms
-- ARGV[2] = exp_ms
-- ARGV[3] = event_sec  (0 when eventAt is zero)
-- ARGV[4] = event_nsec (0 when eventAt is zero)
-- ARGV[5] = max_entries
-- ARGV[6] = sub
-- Returns {revoked (0|1), ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local exp_ms = tonumber(ARGV[2])
local event_sec = tonumber(ARGV[3])
local event_nsec = tonumber(ARGV[4])
local max_entries = tonumber(ARGV[5])
local sub = ARGV[6]

if not now_ms or not exp_ms or not event_sec or not event_nsec or not max_entries or not sub or sub == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if exp_ms <= now_ms or max_entries < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function ts_is_zero(s, n)
  return s == 0 and n == 0
end

local function ts_before(s1, n1, s2, n2)
  return s1 < s2 or (s1 == s2 and n1 < n2)
end

local function ts_after(s1, n1, s2, n2)
  return s1 > s2 or (s1 == s2 and n1 > n2)
end

local function parse_subject_val(raw)
  if not raw then
    return nil, 0, 0
  end
  local e, s, n = string.match(raw, '^(%d+):(-?%d+):(%d+)$')
  if not e then
    return nil, 0, 0
  end
  return tonumber(e), tonumber(s), tonumber(n)
end

local function format_subject_val(e, s, n)
  return string.format('%.0f:%.0f:%.0f', e, s, n)
end

local function current_epoch()
  return tonumber(redis.call('GET', KEYS[1])) or 0
end

local raw_resumed = redis.call('HGET', KEYS[3], sub)
if raw_resumed then
  local res_exp, res_sec, res_nsec = parse_subject_val(raw_resumed)
  if not res_exp or res_exp <= now_ms then
    redis.call('HDEL', KEYS[3], sub)
  elseif not ts_is_zero(event_sec, event_nsec) and not ts_is_zero(res_sec, res_nsec) and ts_before(event_sec, event_nsec, res_sec, res_nsec) then
    return { 0, 1, current_epoch() }
  end
end

local raw_prev = redis.call('HGET', KEYS[2], sub)
if raw_prev then
  local prev_exp, prev_sec, prev_nsec = parse_subject_val(raw_prev)
  if prev_exp and prev_exp > now_ms then
    local new_exp = prev_exp
    if exp_ms > new_exp then
      new_exp = exp_ms
    end
    local new_sec, new_nsec = prev_sec, prev_nsec
    if not ts_is_zero(event_sec, event_nsec) and (ts_is_zero(prev_sec, prev_nsec) or ts_after(event_sec, event_nsec, prev_sec, prev_nsec)) then
      new_sec, new_nsec = event_sec, event_nsec
    end
    redis.call('HSET', KEYS[2], sub, format_subject_val(new_exp, new_sec, new_nsec))
    redis.call('HDEL', KEYS[3], sub)
    local epoch = tonumber(redis.call('INCR', KEYS[1]))
    return { 1, 1, epoch }
  else
    redis.call('HDEL', KEYS[2], sub)
  end
end

local total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[4]))
if total >= max_entries then
  local sub_all = redis.call('HGETALL', KEYS[2])
  local min_sub_key, min_sub_exp = nil, nil
  for i = 1, #sub_all, 2 do
    local k, v = sub_all[i], sub_all[i + 1]
    local e = parse_subject_val(v)
    if not e or e <= now_ms then
      redis.call('HDEL', KEYS[2], k)
    elseif not min_sub_exp or e < min_sub_exp then
      min_sub_key, min_sub_exp = k, e
    end
  end

  local jti_all = redis.call('HGETALL', KEYS[4])
  local min_jti_key, min_jti_exp = nil, nil
  for i = 1, #jti_all, 2 do
    local k, v = jti_all[i], jti_all[i + 1]
    local e = tonumber(v)
    if not e or e <= now_ms then
      redis.call('HDEL', KEYS[4], k)
    elseif not min_jti_exp or e < min_jti_exp then
      min_jti_key, min_jti_exp = k, e
    end
  end

  total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[4]))
  if total >= max_entries then
    local evict_sub = false
    local min_key, min_exp = nil, nil
    if min_jti_exp and (not min_sub_exp or min_jti_exp <= min_sub_exp) then
      evict_sub, min_key, min_exp = false, min_jti_key, min_jti_exp
    elseif min_sub_exp then
      evict_sub, min_key, min_exp = true, min_sub_key, min_sub_exp
    end
    if not min_exp or exp_ms <= min_exp then
      return { 0, 0, current_epoch() }
    end
    if evict_sub then
      redis.call('HDEL', KEYS[2], min_key)
    else
      redis.call('HDEL', KEYS[4], min_key)
    end
  end
end

redis.call('HSET', KEYS[2], sub, format_subject_val(exp_ms, event_sec, event_nsec))
redis.call('HDEL', KEYS[3], sub)
local epoch = tonumber(redis.call('INCR', KEYS[1]))
return { 1, 1, epoch }
