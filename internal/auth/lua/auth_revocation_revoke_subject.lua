-- auth_revocation_revoke_subject.lua — Atomically revokes a subject in {auth}:revocation:*.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:resumed
--   KEYS[4] = {auth}:revocation:jtis
--   KEYS[5] = {auth}:revocation:subjects:exp
--   KEYS[6] = {auth}:revocation:resumed:exp
--   KEYS[7] = {auth}:revocation:jtis:exp
--   KEYS[8] = {auth}:revocation:changes
-- ARGV[1] = now_ms
-- ARGV[2] = exp_ms
-- ARGV[3] = event_sec  (0 when eventAt is zero)
-- ARGV[4] = event_nsec (0 when eventAt is zero)
-- ARGV[5] = max_entries
-- ARGV[6] = sub
-- ARGV[7] = changes_maxlen
-- Returns {revoked (0|1), ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local exp_ms = tonumber(ARGV[2])
local event_sec = tonumber(ARGV[3])
local event_nsec = tonumber(ARGV[4])
local max_entries = tonumber(ARGV[5])
local sub = ARGV[6]
local changes_maxlen = tonumber(ARGV[7]) or 4096

if not now_ms or not exp_ms or not event_sec or not event_nsec or not max_entries or not sub or sub == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if exp_ms <= now_ms or max_entries < 1 or changes_maxlen < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local PRUNE_LIMIT = 64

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

-- Rolling-upgrade lazy index rebuild when hash and expiry ZSET counts drift.
local function ensure_subject_index()
  local hlen = tonumber(redis.call('HLEN', KEYS[2]))
  local zlen = tonumber(redis.call('ZCOUNT', KEYS[5], '-inf', '+inf'))
  if hlen ~= zlen then
    redis.call('DEL', KEYS[5])
    if hlen > 0 then
      local all = redis.call('HGETALL', KEYS[2])
      for i = 1, #all, 2 do
        local k, v = all[i], all[i + 1]
        local e = parse_subject_val(v)
        if not e or e <= now_ms then
          redis.call('HDEL', KEYS[2], k)
        else
          redis.call('ZADD', KEYS[5], e, k)
        end
      end
    end
  end
end

local function ensure_jti_index()
  local hlen = tonumber(redis.call('HLEN', KEYS[4]))
  local zlen = tonumber(redis.call('ZCOUNT', KEYS[7], '-inf', '+inf'))
  if hlen ~= zlen then
    redis.call('DEL', KEYS[7])
    if hlen > 0 then
      local all = redis.call('HGETALL', KEYS[4])
      for i = 1, #all, 2 do
        local k, v = all[i], all[i + 1]
        local e = tonumber(v)
        if not e or e <= now_ms then
          redis.call('HDEL', KEYS[4], k)
        else
          redis.call('ZADD', KEYS[7], e, k)
        end
      end
    end
  end
end

local function emit_sub_set(epoch, k, e, s, n, evicted_key, evicted_type)
  local ep_str = string.format('%.0f', epoch)
  local exp_str = string.format('%.0f', e)
  local es_str = string.format('%.0f', s)
  local en_str = string.format('%.0f', n)
  if evicted_key then
    redis.call('XADD', KEYS[8], 'MAXLEN', '~', changes_maxlen, '*',
      'ep', ep_str, 'op', 'sub_set', 'k', k, 'exp', exp_str, 'es', es_str, 'en', en_str,
      'ek', evicted_key, 'et', evicted_type)
  else
    redis.call('XADD', KEYS[8], 'MAXLEN', '~', changes_maxlen, '*',
      'ep', ep_str, 'op', 'sub_set', 'k', k, 'exp', exp_str, 'es', es_str, 'en', en_str)
  end
end

ensure_subject_index()
ensure_jti_index()

local raw_resumed = redis.call('HGET', KEYS[3], sub)
if raw_resumed then
  local res_exp, res_sec, res_nsec = parse_subject_val(raw_resumed)
  if not res_exp or res_exp <= now_ms then
    redis.call('HDEL', KEYS[3], sub)
    redis.call('ZREM', KEYS[6], sub)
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
    redis.call('ZADD', KEYS[5], new_exp, sub)
    redis.call('HDEL', KEYS[3], sub)
    redis.call('ZREM', KEYS[6], sub)
    local epoch = tonumber(redis.call('INCR', KEYS[1]))
    emit_sub_set(epoch, sub, new_exp, new_sec, new_nsec, nil, nil)
    return { 1, 1, epoch }
  else
    redis.call('HDEL', KEYS[2], sub)
    redis.call('ZREM', KEYS[5], sub)
  end
end

local evicted_key, evicted_type = nil, nil
local total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[4]))
if total >= max_entries then
  while total >= max_entries do
    local pruned = 0
    local exp_subs = redis.call('ZRANGEBYSCORE', KEYS[5], '-inf', now_ms, 'LIMIT', 0, PRUNE_LIMIT)
    if #exp_subs > 0 then
      redis.call('HDEL', KEYS[2], unpack(exp_subs))
      redis.call('ZREM', KEYS[5], unpack(exp_subs))
      pruned = pruned + #exp_subs
    end

    local exp_jtis = redis.call('ZRANGEBYSCORE', KEYS[7], '-inf', now_ms, 'LIMIT', 0, PRUNE_LIMIT)
    if #exp_jtis > 0 then
      redis.call('HDEL', KEYS[4], unpack(exp_jtis))
      redis.call('ZREM', KEYS[7], unpack(exp_jtis))
      pruned = pruned + #exp_jtis
    end

    total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[4]))
    if pruned == 0 then
      break
    end
  end

  if total >= max_entries then
    local sub_top = redis.call('ZRANGE', KEYS[5], 0, 0, 'WITHSCORES')
    local jti_top = redis.call('ZRANGE', KEYS[7], 0, 0, 'WITHSCORES')
    local min_sub_key, min_sub_exp = nil, nil
    if #sub_top >= 2 then
      min_sub_key, min_sub_exp = sub_top[1], tonumber(sub_top[2])
    end
    local min_jti_key, min_jti_exp = nil, nil
    if #jti_top >= 2 then
      min_jti_key, min_jti_exp = jti_top[1], tonumber(jti_top[2])
    end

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
      redis.call('ZREM', KEYS[5], min_key)
      evicted_key, evicted_type = min_key, 'sub'
    else
      redis.call('HDEL', KEYS[4], min_key)
      redis.call('ZREM', KEYS[7], min_key)
      evicted_key, evicted_type = min_key, 'jti'
    end
  end
end

redis.call('HSET', KEYS[2], sub, format_subject_val(exp_ms, event_sec, event_nsec))
redis.call('ZADD', KEYS[5], exp_ms, sub)
redis.call('HDEL', KEYS[3], sub)
redis.call('ZREM', KEYS[6], sub)
local epoch = tonumber(redis.call('INCR', KEYS[1]))
emit_sub_set(epoch, sub, exp_ms, event_sec, event_nsec, evicted_key, evicted_type)
return { 1, 1, epoch }
