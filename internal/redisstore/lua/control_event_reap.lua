-- control_event_reap.lua — atomically reap expired or excess KindEvent entities,
-- their lifecycle counters, canonical index, arrival index, and secondary filter
-- indexes, and monotonically advance the durable retention watermark in arrival:meta.
--
-- Single slot: all KEYS share the same {tenant:ctl-event} hash tag.
-- KEYS[1]              = {tenant:ctl-event}:idx
-- KEYS[2]              = {tenant:ctl-event}:idx:arrival
-- KEYS[3]              = {tenant:ctl-event}:arrival:meta
-- KEYS[3+(i-1)*4 + 1]  = {tenant:ctl-event}:ent:<id_i>
-- KEYS[3+(i-1)*4 + 2]  = {tenant:ctl-event}:life:<id_i>
-- KEYS[3+(i-1)*4 + 3]  = {tenant:ctl-event}:idx:type:<sha256> or :idx:type:none
-- KEYS[3+(i-1)*4 + 4]  = {tenant:ctl-event}:idx:job:<sha256> or :idx:job:none
-- ARGV[1]              = now_ms (integer >= 0)
-- ARGV[2]              = max_age_ms (integer >= 0; 0 disables age pruning)
-- ARGV[3]              = max_entries (integer >= 0; 0 disables count pruning)
-- ARGV[3+i]            = id_i
-- Returns [reaped_count, retention_floor_seq, retention_floor_id] or redis.error_reply.

if #KEYS < 3 or ((#KEYS - 3) % 4) ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local n = (#KEYS - 3) / 4
if #ARGV ~= 3 + n then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
local max_age_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
if not now_ms or now_ms < 0 or now_ms > 9007199254740991 or now_ms % 1 ~= 0 or
   not max_age_ms or max_age_ms < 0 or max_age_ms > 9007199254740991 or max_age_ms % 1 ~= 0 or
   not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 then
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
local type_none = base .. ':idx:type:none'
local job_none = base .. ':idx:job:none'

for i = 1, n do
  local id = ARGV[3 + i]
  local k = 3 + (i - 1) * 4
  if type(id) ~= 'string' or id == '' or
     KEYS[k + 1] ~= base .. ':ent:' .. id or
     KEYS[k + 2] ~= base .. ':life:' .. id or
     not has_prefix(KEYS[k + 3], type_prefix) or
     not has_prefix(KEYS[k + 4], job_prefix) then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local idx_total = redis.call('ZCARD', KEYS[1])
local arrival_total = redis.call('ZCARD', KEYS[2])
local total = idx_total
if arrival_total > total then
  total = arrival_total
end

local reaped = 0
local max_pruned_seq = 0
local max_pruned_seq_id = ''
local max_legacy_id = ''

for i = 1, n do
  local id = ARGV[3 + i]
  local k = 3 + (i - 1) * 4
  local created_raw = redis.call('HGET', KEYS[k + 1], 'created_ms')
  local should_reap = false
  if created_raw == false then
    should_reap = true
  else
    local created_ms = tonumber(created_raw)
    local expired = max_age_ms > 0 and created_ms ~= nil and (now_ms - created_ms) > max_age_ms
    local excess = max_entries > 0 and total > max_entries
    should_reap = expired or excess
  end
  if should_reap then
    local arrival_score = tonumber(redis.call('ZSCORE', KEYS[2], id))
    local del_ent = redis.call('DEL', KEYS[k + 1])
    local del_life = redis.call('DEL', KEYS[k + 2])
    local rem_idx = redis.call('ZREM', KEYS[1], id)
    local rem_arr = redis.call('ZREM', KEYS[2], id)
    if KEYS[k + 3] ~= type_none then
      redis.call('ZREM', KEYS[k + 3], id)
    end
    if KEYS[k + 4] ~= job_none then
      redis.call('ZREM', KEYS[k + 4], id)
    end
    if del_ent > 0 or del_life > 0 or rem_idx > 0 or rem_arr > 0 then
      reaped = reaped + 1
      if rem_idx > 0 and idx_total > 0 then
        idx_total = idx_total - 1
      end
      if rem_arr > 0 and arrival_total > 0 then
        arrival_total = arrival_total - 1
      end
      total = idx_total
      if arrival_total > total then
        total = arrival_total
      end
      if arrival_score ~= nil then
        if arrival_score > max_pruned_seq then
          max_pruned_seq = arrival_score
          max_pruned_seq_id = id
        end
      elseif max_legacy_id == '' or id > max_legacy_id then
        max_legacy_id = id
      end
    end
  end
end

local meta = redis.call('HMGET', KEYS[3], 'retention_floor_seq', 'retention_floor_id')
local floor_seq = tonumber(meta[1]) or 0
local floor_id = meta[2]
if floor_id == false then
  floor_id = ''
end

if reaped > 0 then
  local first_retained = redis.call('ZRANGE', KEYS[1], 0, 0)
  local min_retained_id = ''
  if #first_retained > 0 then
    min_retained_id = first_retained[1]
  end

  local candidate_id = ''
  if max_pruned_seq > floor_seq then
    floor_seq = max_pruned_seq
    candidate_id = max_pruned_seq_id
  elseif max_pruned_seq == 0 and max_legacy_id ~= '' then
    candidate_id = max_legacy_id
  end

  if candidate_id ~= '' and (floor_id == '' or candidate_id > floor_id) then
    if min_retained_id == '' or candidate_id < min_retained_id then
      floor_id = candidate_id
    end
  end
  redis.call('HSET', KEYS[3],
    'retention_floor_seq', string.format('%.0f', floor_seq),
    'retention_floor_id', floor_id,
    'retention_updated_ms', string.format('%.0f', now_ms))
end

return { reaped, floor_seq, floor_id }
