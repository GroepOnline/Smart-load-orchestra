-- auth_revocation_revoke_jti.lua — Atomically revokes a jti or sid in {auth}:revocation:*.
-- A JTI revocation never evicts an active subject revocation.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:jtis
--   KEYS[4] = {auth}:revocation:subjects:exp
--   KEYS[5] = {auth}:revocation:jtis:exp
--   KEYS[6] = {auth}:revocation:changes
-- ARGV[1] = now_ms
-- ARGV[2] = exp_ms
-- ARGV[3] = max_entries
-- ARGV[4] = jti
-- ARGV[5] = changes_maxlen
-- Returns {ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local exp_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
local jti = ARGV[4]
local changes_maxlen = tonumber(ARGV[5]) or 4096

if not now_ms or not exp_ms or not max_entries or not jti or jti == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if exp_ms <= now_ms or max_entries < 1 or changes_maxlen < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local PRUNE_LIMIT = 64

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

local function ensure_subject_index()
  local hlen = tonumber(redis.call('HLEN', KEYS[2]))
  local zlen = tonumber(redis.call('ZCOUNT', KEYS[4], '-inf', '+inf'))
  if hlen ~= zlen then
    redis.call('DEL', KEYS[4])
    if hlen > 0 then
      local all = redis.call('HGETALL', KEYS[2])
      for i = 1, #all, 2 do
        local k, v = all[i], all[i + 1]
        local e = parse_subject_exp(v)
        if not e or e <= now_ms then
          redis.call('HDEL', KEYS[2], k)
        else
          redis.call('ZADD', KEYS[4], e, k)
        end
      end
    end
  end
end

local function ensure_jti_index()
  local hlen = tonumber(redis.call('HLEN', KEYS[3]))
  local zlen = tonumber(redis.call('ZCOUNT', KEYS[5], '-inf', '+inf'))
  if hlen ~= zlen then
    redis.call('DEL', KEYS[5])
    if hlen > 0 then
      local all = redis.call('HGETALL', KEYS[3])
      for i = 1, #all, 2 do
        local k, v = all[i], all[i + 1]
        local e = tonumber(v)
        if not e or e <= now_ms then
          redis.call('HDEL', KEYS[3], k)
        else
          redis.call('ZADD', KEYS[5], e, k)
        end
      end
    end
  end
end

local function emit_jti_set(epoch, k, e, evicted_key)
  local ep_str = string.format('%.0f', epoch)
  local exp_str = string.format('%.0f', e)
  if evicted_key then
    redis.call('XADD', KEYS[6], 'MAXLEN', '~', changes_maxlen, '*',
      'ep', ep_str, 'op', 'jti_set', 'k', k, 'exp', exp_str,
      'ek', evicted_key, 'et', 'jti')
  else
    redis.call('XADD', KEYS[6], 'MAXLEN', '~', changes_maxlen, '*',
      'ep', ep_str, 'op', 'jti_set', 'k', k, 'exp', exp_str)
  end
end

ensure_subject_index()
ensure_jti_index()

local raw_prev = redis.call('HGET', KEYS[3], jti)
if raw_prev then
  local prev_exp = tonumber(raw_prev)
  if prev_exp and prev_exp > now_ms then
    if exp_ms > prev_exp then
      redis.call('HSET', KEYS[3], jti, string.format('%.0f', exp_ms))
      redis.call('ZADD', KEYS[5], exp_ms, jti)
      local epoch = tonumber(redis.call('INCR', KEYS[1]))
      emit_jti_set(epoch, jti, exp_ms, nil)
      return { 1, epoch }
    end
    return { 1, current_epoch() }
  else
    redis.call('HDEL', KEYS[3], jti)
    redis.call('ZREM', KEYS[5], jti)
  end
end

local evicted_key = nil
local total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[3]))
if total >= max_entries then
  while total >= max_entries do
    local pruned = 0
    local exp_subs = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now_ms, 'LIMIT', 0, PRUNE_LIMIT)
    if #exp_subs > 0 then
      redis.call('HDEL', KEYS[2], unpack(exp_subs))
      redis.call('ZREM', KEYS[4], unpack(exp_subs))
      pruned = pruned + #exp_subs
    end

    local exp_jtis = redis.call('ZRANGEBYSCORE', KEYS[5], '-inf', now_ms, 'LIMIT', 0, PRUNE_LIMIT)
    if #exp_jtis > 0 then
      redis.call('HDEL', KEYS[3], unpack(exp_jtis))
      redis.call('ZREM', KEYS[5], unpack(exp_jtis))
      pruned = pruned + #exp_jtis
    end

    total = tonumber(redis.call('HLEN', KEYS[2])) + tonumber(redis.call('HLEN', KEYS[3]))
    if pruned == 0 then
      break
    end
  end

  if total >= max_entries then
    local jti_top = redis.call('ZRANGE', KEYS[5], 0, 0, 'WITHSCORES')
    local min_jti_key, min_jti_exp = nil, nil
    if #jti_top >= 2 then
      min_jti_key, min_jti_exp = jti_top[1], tonumber(jti_top[2])
    end
    if not min_jti_exp or exp_ms <= min_jti_exp then
      return { 0, current_epoch() }
    end
    redis.call('HDEL', KEYS[3], min_jti_key)
    redis.call('ZREM', KEYS[5], min_jti_key)
    evicted_key = min_jti_key
  end
end

redis.call('HSET', KEYS[3], jti, string.format('%.0f', exp_ms))
redis.call('ZADD', KEYS[5], exp_ms, jti)
local epoch = tonumber(redis.call('INCR', KEYS[1]))
emit_jti_set(epoch, jti, exp_ms, evicted_key)
return { 1, epoch }
