-- auth_revocation_unrevoke_subject.lua — Atomically clears a subject revocation
-- and records a bounded resume watermark in {auth}:revocation:*.
--
-- Single slot:
--   KEYS[1] = {auth}:revocation:epoch
--   KEYS[2] = {auth}:revocation:subjects
--   KEYS[3] = {auth}:revocation:resumed
-- ARGV[1] = now_ms
-- ARGV[2] = ttl_ms (0 when no explicit watermark TTL)
-- ARGV[3] = event_sec  (0 when eventAt is zero)
-- ARGV[4] = event_nsec (0 when eventAt is zero)
-- ARGV[5] = max_entries
-- ARGV[6] = sub
-- Returns {cleared (0|1), ok (0|1), epoch}.

local now_ms = tonumber(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
local event_sec = tonumber(ARGV[3])
local event_nsec = tonumber(ARGV[4])
local max_entries = tonumber(ARGV[5])
local sub = ARGV[6]

if not now_ms or not ttl_ms or not event_sec or not event_nsec or not max_entries or not sub or sub == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
if ttl_ms < 0 or max_entries < 1 then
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
  end
end

if exists and not ts_is_zero(event_sec, event_nsec) and not ts_is_zero(entry_sec, entry_nsec) and ts_before(event_sec, event_nsec, entry_sec, entry_nsec) then
  return { 0, 1, current_epoch() }
end

local mutated = false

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
        mutated = true
      end
    else
      if tonumber(redis.call('HLEN', KEYS[3])) >= max_entries then
        local res_all = redis.call('HGETALL', KEYS[3])
        local min_key, min_exp = nil, nil
        for i = 1, #res_all, 2 do
          local k, v = res_all[i], res_all[i + 1]
          local e = parse_subject_val(v)
          if not e or e <= now_ms then
            redis.call('HDEL', KEYS[3], k)
          elseif not min_exp or e < min_exp then
            min_key, min_exp = k, e
          end
        end
        if tonumber(redis.call('HLEN', KEYS[3])) >= max_entries then
          if not min_exp or watermark_exp <= min_exp then
            return { 0, 0, current_epoch() }
          end
          redis.call('HDEL', KEYS[3], min_key)
        end
      end
      redis.call('HSET', KEYS[3], sub, format_subject_val(watermark_exp, event_sec, event_nsec))
      mutated = true
    end
  end
end

if exists then
  redis.call('HDEL', KEYS[2], sub)
  mutated = true
end

local epoch = current_epoch()
if mutated then
  epoch = tonumber(redis.call('INCR', KEYS[1]))
end
if exists then
  return { 1, 1, epoch }
end
return { 0, 1, epoch }
