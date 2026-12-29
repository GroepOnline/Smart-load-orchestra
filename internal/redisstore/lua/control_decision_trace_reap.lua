-- control_decision_trace_reap.lua — atomically reap expired or excess
-- KindDecisionTrace entities and lifecycle counters while preserving all
-- traces inside the minimum retention floor (above the accept lease TTL).
--
-- Single slot: all KEYS share the {tenant:ctl-decision-trace} hash tag.
-- KEYS[1] = {tenant:ctl-decision-trace}:idx
-- For candidate i = 1..N (base_k = 1 + (i - 1) * 2):
--   KEYS[base_k + 1] = {tenant:ctl-decision-trace}:ent:<id_i>
--   KEYS[base_k + 2] = {tenant:ctl-decision-trace}:life:<id_i>
-- ARGV[1] = now_ms
-- ARGV[2] = max_age_ms (integer >= 1)
-- ARGV[3] = max_entries (integer >= 1)
-- ARGV[4] = min_retention_ms (integer >= 1, <= max_age_ms)
-- ARGV[5..N+4] = id_i
-- Returns the number of reaped decision traces or redis.error_reply.

if #ARGV < 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local count = #ARGV - 4
if #KEYS ~= 1 + count * 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
local max_age_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
local min_retention_ms = tonumber(ARGV[4])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not max_age_ms or max_age_ms < 1 or max_age_ms > 9007199254740991 or max_age_ms % 1 ~= 0 or
  not max_entries or max_entries < 1 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 or
  not min_retention_ms or min_retention_ms < 1 or min_retention_ms > max_age_ms or min_retention_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

for i = 1, count do
  local id = ARGV[i + 4]
  local base_k = 1 + (i - 1) * 2
  if type(id) ~= 'string' or id == '' or
    KEYS[base_k + 1] ~= base .. ':ent:' .. id or
    KEYS[base_k + 2] ~= base .. ':life:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local cutoff_ms = now_ms - max_age_ms
local min_cutoff_ms = now_ms - min_retention_ms
local cur_count = redis.call('ZCARD', KEYS[1])
local reaped = 0

for i = 1, count do
  local id = ARGV[i + 4]
  local base_k = 1 + (i - 1) * 2
  local created_raw = redis.call('HGET', KEYS[base_k + 1], 'created_ms')
  local eligible = false
  if created_raw == false then
    eligible = true
  else
    local updated_raw = redis.call('HGET', KEYS[base_k + 1], 'updated_ms')
    local ts_ms = tonumber(updated_raw) or tonumber(created_raw)
    if not ts_ms then
      eligible = true
    elseif ts_ms <= min_cutoff_ms and (ts_ms <= cutoff_ms or cur_count > max_entries) then
      eligible = true
    end
  end
  if eligible then
    redis.call('DEL', KEYS[base_k + 1])
    redis.call('DEL', KEYS[base_k + 2])
    local removed_idx = redis.call('ZREM', KEYS[1], id)
    if removed_idx > 0 and cur_count > 0 then
      cur_count = cur_count - 1
    end
    reaped = reaped + 1
  end
end

return reaped
