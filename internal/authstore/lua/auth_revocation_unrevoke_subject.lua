-- auth_revocation_unrevoke_subject.lua — Atomically clears a subject revocation
-- and records a bounded resume watermark in {auth}:revocation:*.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:resumed
--   KEYS[4] = {auth}:revocation:subjects:exp
--   KEYS[5] = {auth}:revocation:resumed:exp
--   KEYS[6] = {auth}:revocation:changes
-- ARGV[1] = now_ms
-- ARGV[2] = ttl_ms (0 when no explicit watermark TTL)
-- ARGV[3] = event_sec  (0 when eventAt is zero)
-- ARGV[4] = event_nsec (0 when eventAt is zero)
-- ARGV[5] = max_entries
-- ARGV[6] = sub
-- ARGV[7] = changes_maxlen
-- Returns {cleared (0|1), ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
local event_sec = tonumber(ARGV[3])
local event_nsec = tonumber(ARGV[4])
local max_entries = tonumber(ARGV[5])
local sub = ARGV[6]
local changes_maxlen = tonumber(ARGV[7]) or 4096

if not now_ms or not ttl_ms or not event_sec or not event_nsec or not max_entries or not sub or sub == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if ttl_ms < 0 or max_entries < 1 or changes_maxlen < 1 then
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

local function ensure_resumed_index()
  local hlen = tonumber(redis.call('HLEN', KEYS[3]))
  local zlen = tonumber(redis.call('ZCOUNT', KEYS[5], '-inf', '+inf'))
  if hlen ~= zlen then
    redis.call('DEL', KEYS[5])
    if hlen > 0 then
      local all = redis.call('HGETALL', KEYS[3])
      for i = 1, #all, 2 do
        local k, v = all[i], all[i + 1]
        local e = parse_subject_val(v)
        if not e or e <= now_ms then
          redis.call('HDEL', KEYS[3], k)
        else
          redis.call('ZADD', KEYS[5], e, k)
        end
      end
    end
  end
end

ensure_resumed_index()

local exists = false
local entry_exp, entry_sec, entry_nsec = 0, 0, 0
local raw_sub = redis.call('HGET', KEYS[2], sub)
if raw_sub then
  local e, s, n = parse_subject_val(raw_sub)
  if e and e > now_ms then
    exists = true
    entry_exp, entry_sec, entry_nsec = e, s, n
  else
    redis.call('HDEL', KEYS[2], sub)
    redis.call('ZREM', KEYS[4], sub)
  end
end

if exists and not ts_is_zero(event_sec, event_nsec) and not ts_is_zero(entry_sec, entry_nsec) and ts_before(event_sec, event_nsec, entry_sec, entry_nsec) then
  return { 0, 1, current_epoch() }
end

local mutated = false
local has_resume = false
local res_exp_out, res_sec_out, res_nsec_out = 0, 0, 0
local evicted_res_key = nil

if not ts_is_zero(event_sec, event_nsec) then
  local watermark_exp = entry_exp
  if ttl_ms > 0 then
    local candidate = now_ms + ttl_ms
    if candidate > watermark_exp then
      watermark_exp = candidate
    end
  end
  if watermark_exp > now_ms then
    local raw_prev_res = redis.call('HGET', KEYS[3], sub)
    local prev_res_active = false
    local prev_res_exp, prev_res_sec, prev_res_nsec = 0, 0, 0
    if raw_prev_res then
      local e, s, n = parse_subject_val(raw_prev_res)
      if e and e > now_ms then
        prev_res_active = true
        prev_res_exp, prev_res_sec, prev_res_nsec = e, s, n
      else
        redis.call('HDEL', KEYS[3], sub)
        redis.call('ZREM', KEYS[5], sub)
      end
    end
    if prev_res_active then
      if not ts_before(event_sec, event_nsec, prev_res_sec, prev_res_nsec) then
        local new_exp = prev_res_exp
        if watermark_exp > new_exp then
          new_exp = watermark_exp
        end
        local new_sec, new_nsec = prev_res_sec, prev_res_nsec
        if ts_after(event_sec, event_nsec, prev_res_sec, prev_res_nsec) then
          new_sec, new_nsec = event_sec, event_nsec
        end
        redis.call('HSET', KEYS[3], sub, format_subject_val(new_exp, new_sec, new_nsec))
        redis.call('ZADD', KEYS[5], new_exp, sub)
        mutated = true
        has_resume = true
        res_exp_out, res_sec_out, res_nsec_out = new_exp, new_sec, new_nsec
      end
    else
      local res_len = tonumber(redis.call('HLEN', KEYS[3]))
      if res_len >= max_entries then
        local pruned_res = false
        while res_len >= max_entries do
          local exp_res = redis.call('ZRANGEBYSCORE', KEYS[5], '-inf', now_ms, 'LIMIT', 0, PRUNE_LIMIT)
          if #exp_res == 0 then
            break
          end
          redis.call('HDEL', KEYS[3], unpack(exp_res))
          redis.call('ZREM', KEYS[5], unpack(exp_res))
          pruned_res = true
          res_len = tonumber(redis.call('HLEN', KEYS[3]))
        end
        if res_len >= max_entries then
          local res_top = redis.call('ZRANGE', KEYS[5], 0, 0, 'WITHSCORES')
          local min_key, min_exp = nil, nil
          if #res_top >= 2 then
            min_key, min_exp = res_top[1], tonumber(res_top[2])
          end
          if not min_exp or watermark_exp <= min_exp then
            if pruned_res then
              local epoch = tonumber(redis.call('INCR', KEYS[1]))
              redis.call('XADD', KEYS[6], 'MAXLEN', '~', changes_maxlen, '*',
                'ep', string.format('%.0f', epoch),
                'op', 'sub_del',
                'k', sub,
                'cl', '0',
                'es', string.format('%.0f', event_sec),
                'en', string.format('%.0f', event_nsec))
              return { 0, 0, epoch }
            end
            return { 0, 0, current_epoch() }
          end
          redis.call('HDEL', KEYS[3], min_key)
          redis.call('ZREM', KEYS[5], min_key)
          evicted_res_key = min_key
        end
      end
      redis.call('HSET', KEYS[3], sub, format_subject_val(watermark_exp, event_sec, event_nsec))
      redis.call('ZADD', KEYS[5], watermark_exp, sub)
      mutated = true
      has_resume = true
      res_exp_out, res_sec_out, res_nsec_out = watermark_exp, event_sec, event_nsec
    end
  end
end

if exists then
  redis.call('HDEL', KEYS[2], sub)
  redis.call('ZREM', KEYS[4], sub)
  mutated = true
end

local epoch = current_epoch()
if mutated then
  epoch = tonumber(redis.call('INCR', KEYS[1]))
  local fields = {
    'ep', string.format('%.0f', epoch),
    'op', 'sub_del',
    'k', sub,
    'cl', exists and '1' or '0',
    'es', string.format('%.0f', event_sec),
    'en', string.format('%.0f', event_nsec),
  }
  if has_resume then
    fields[#fields + 1] = 'rexp'
    fields[#fields + 1] = string.format('%.0f', res_exp_out)
    fields[#fields + 1] = 'res'
    fields[#fields + 1] = string.format('%.0f', res_sec_out)
    fields[#fields + 1] = 'ren'
    fields[#fields + 1] = string.format('%.0f', res_nsec_out)
  end
  if evicted_res_key then
    fields[#fields + 1] = 'ek'
    fields[#fields + 1] = evicted_res_key
    fields[#fields + 1] = 'et'
    fields[#fields + 1] = 'res'
  end
  redis.call('XADD', KEYS[6], 'MAXLEN', '~', changes_maxlen, '*', unpack(fields))
end
if exists then
  return { 1, 1, epoch }
end
return { 0, 1, epoch }
