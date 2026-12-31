-- control_decision_trace_reap.lua — atomically reap expired or excess
-- KindDecisionTrace entities, their lifecycle counters, and canonical index
-- while enforcing a minimum retention floor above the accept lease TTL.
--
-- Single slot: all KEYS share the same {tenant:ctl-decision-trace} hash tag.
-- KEYS[1]              = {tenant:ctl-decision-trace}:idx
-- KEYS[2]              = {tenant:ctl-decision-trace}:idx:created
-- KEYS[2+(i-1)*2 + 1]  = {tenant:ctl-decision-trace}:ent:<id_i>
-- KEYS[2+(i-1)*2 + 2]  = {tenant:ctl-decision-trace}:life:<id_i>
-- ARGV[1]              = now_ms (integer >= 0)
-- ARGV[2]              = max_age_ms (integer >= 0; 0 disables age pruning)
-- ARGV[3]              = max_entries (integer >= 0; 0 disables count pruning)
-- ARGV[4]              = min_retention_ms (integer >= 0; never prune younger than this)
-- ARGV[4+i]            = id_i
-- Returns reaped_count or redis.error_reply.

if #KEYS < 2 or ((#KEYS - 2) % 2) ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local n = (#KEYS - 2) / 2
if #ARGV ~= 4 + n then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
local max_age_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])
local min_retention_ms = tonumber(ARGV[4])
if not now_ms or now_ms < 0 or now_ms > 9007199254740991 or now_ms % 1 ~= 0 or
   not max_age_ms or max_age_ms < 0 or max_age_ms > 9007199254740991 or max_age_ms % 1 ~= 0 or
   not max_entries or max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 or
   not min_retention_ms or min_retention_ms < 0 or min_retention_ms > 9007199254740991 or min_retention_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] ~= base .. ':idx:created' then
  return redis.error_reply('ERR_BAD_INPUT')
end

for i = 1, n do
  local id = ARGV[4 + i]
  local k = 2 + (i - 1) * 2
  if type(id) ~= 'string' or id == '' or
     KEYS[k + 1] ~= base .. ':ent:' .. id or
     KEYS[k + 2] ~= base .. ':life:' .. id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local total = redis.call('ZCARD', KEYS[1])
local reaped = 0
local excess_candidates = {}

for i = 1, n do
  local id = ARGV[4 + i]
  local k = 2 + (i - 1) * 2
  local created_raw = redis.call('HGET', KEYS[k + 1], 'created_ms')
  if created_raw == false then
    local del_life = redis.call('DEL', KEYS[k + 2])
    local rem_idx = redis.call('ZREM', KEYS[1], id)
    local rem_created = redis.call('ZREM', KEYS[2], id)
    if del_life > 0 or rem_idx > 0 or rem_created > 0 then
      reaped = reaped + 1
      if rem_idx > 0 and total > 0 then
        total = total - 1
      end
    end
  else
    local created_ms = tonumber(created_raw)
    local age_ms = 0
    if created_ms ~= nil and now_ms > created_ms then
      age_ms = now_ms - created_ms
    end
    local protected = min_retention_ms > 0 and (created_ms == nil or age_ms < min_retention_ms)
    if not protected then
      local expired = max_age_ms > 0 and created_ms ~= nil and age_ms > max_age_ms
      if expired then
        redis.call('DEL', KEYS[k + 1])
        redis.call('DEL', KEYS[k + 2])
        local rem_idx = redis.call('ZREM', KEYS[1], id)
        redis.call('ZREM', KEYS[2], id)
        reaped = reaped + 1
        if rem_idx > 0 and total > 0 then
          total = total - 1
        end
      elseif max_entries > 0 then
        excess_candidates[#excess_candidates + 1] = {
          k = k,
          id = id,
          created_ms = created_ms or 0,
        }
      end
    end
  end
end

if max_entries > 0 and total > max_entries and #excess_candidates > 0 then
  table.sort(excess_candidates, function(a, b)
    if a.created_ms ~= b.created_ms then
      return a.created_ms < b.created_ms
    end
    return a.id < b.id
  end)
  for i = 1, #excess_candidates do
    if total <= max_entries then
      break
    end
    local c = excess_candidates[i]
    redis.call('DEL', KEYS[c.k + 1])
    redis.call('DEL', KEYS[c.k + 2])
    local rem_idx = redis.call('ZREM', KEYS[1], c.id)
    redis.call('ZREM', KEYS[2], c.id)
    reaped = reaped + 1
    if rem_idx > 0 and total > 0 then
      total = total - 1
    end
  end
end

return reaped
