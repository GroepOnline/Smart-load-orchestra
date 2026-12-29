-- control_event_reap.lua — atomically reap expired or excess KindEvent
-- entities, lifecycle counters, canonical/arrival/secondary indexes, and
-- advance the durable retention watermark in {tenant:ctl-event}:arrival:meta.
--
-- Single slot: all KEYS share the {tenant:ctl-event} hash tag.
-- KEYS[1] = {tenant:ctl-event}:idx
-- KEYS[2] = {tenant:ctl-event}:idx:arrival
-- KEYS[3] = {tenant:ctl-event}:arrival:meta
-- For candidate i = 1..N (base_k = 3 + (i - 1) * 4):
--   KEYS[base_k + 1] = {tenant:ctl-event}:ent:<id_i>
--   KEYS[base_k + 2] = {tenant:ctl-event}:life:<id_i>
--   KEYS[base_k + 3] = {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
--   KEYS[base_k + 4] = {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- ARGV[1] = now_ms
-- ARGV[2] = max_age_ms (integer >= 1)
-- ARGV[3] = max_entries (integer >= 1)
-- ARGV[4..N+3] = id_i
-- Returns the number of reaped events or redis.error_reply.

if #ARGV < 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local count = #ARGV - 3
if #KEYS ~= 3 + count * 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
local max_age_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not max_age_ms or max_age_ms < 1 or max_age_ms > 9007199254740991 or max_age_ms % 1 ~= 0 or
  not max_entries or max_entries < 1 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':idx:arrival' or
  KEYS[3] ~= base .. ':arrival:meta' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local type_prefix = base .. ':idx:type:'
local job_prefix = base .. ':idx:job:'
for i = 1, count do
  local id = ARGV[i + 3]
  local base_k = 3 + (i - 1) * 4
  if type(id) ~= 'string' or id == '' or
    KEYS[base_k + 1] ~= base .. ':ent:' .. id or
    KEYS[base_k + 2] ~= base .. ':life:' .. id or
    not has_prefix(KEYS[base_k + 3], type_prefix) or
    not has_prefix(KEYS[base_k + 4], job_prefix) then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local cutoff_ms = now_ms - max_age_ms
local cur_count = redis.call('ZCARD', KEYS[1])
local reaped = 0
local max_reaped_seq = 0
local max_reaped_id = ''

for i = 1, count do
  local id = ARGV[i + 3]
  local base_k = 3 + (i - 1) * 4
  local created_raw = redis.call('HGET', KEYS[base_k + 1], 'created_ms')
  local eligible = false
  if created_raw == false then
    eligible = true
  else
    local created_ms = tonumber(created_raw)
    if not created_ms or created_ms <= cutoff_ms or cur_count > max_entries then
      eligible = true
    end
  end
  if eligible then
    local arr_score = redis.call('ZSCORE', KEYS[2], id)
    if arr_score ~= false then
      local seq = tonumber(arr_score)
      if seq and seq > max_reaped_seq then
        max_reaped_seq = seq
      end
    end
    if max_reaped_id == '' or id > max_reaped_id then
      max_reaped_id = id
    end
    redis.call('DEL', KEYS[base_k + 1])
    redis.call('DEL', KEYS[base_k + 2])
    local removed_idx = redis.call('ZREM', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
    if KEYS[base_k + 3] ~= base .. ':idx:type:none' then
      redis.call('ZREM', KEYS[base_k + 3], id)
    end
    if KEYS[base_k + 4] ~= base .. ':idx:job:none' then
      redis.call('ZREM', KEYS[base_k + 4], id)
    end
    if removed_idx > 0 and cur_count > 0 then
      cur_count = cur_count - 1
    end
    reaped = reaped + 1
  end
end

if reaped > 0 then
  if max_reaped_seq > 0 then
    local prev_seq = tonumber(redis.call('HGET', KEYS[3], 'retention_floor_seq')) or 0
    if max_reaped_seq > prev_seq then
      redis.call('HSET', KEYS[3], 'retention_floor_seq', max_reaped_seq)
    end
  end
  if max_reaped_id ~= '' then
    local prev_id = redis.call('HGET', KEYS[3], 'retention_floor_id')
    if not prev_id or prev_id == '' or max_reaped_id > prev_id then
      redis.call('HSET', KEYS[3], 'retention_floor_id', max_reaped_id)
    end
  end
  redis.call('HSET', KEYS[3], 'retention_pruned_ms', now_ms)
end

return reaped
