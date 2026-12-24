-- budget_settle.lua — settle a reservation at its actual cost (phase two).
--
-- Idempotent through the 'settled' hash: a repeated settle returns the
-- recorded actual without applying the delta twice.
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- A settle never pushes spent plus remaining reservations past the budget
-- limit; an actual above the reservation estimate is fine only while that
-- invariant still holds.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled   hash: reservation_id -> actual
-- KEYS[5] = {bud:<bid>}:resv_active_exp zset for claimed attempts
-- KEYS[6] = {bud:<bid>}:settled_idx zset: score 0, member <zero_padded_now_ms>:<resv_id>
-- ARGV[1] = resv_id          reservation identifier
-- ARGV[2] = actual           actual cost in units (integer, >= 0)
-- ARGV[3] = now_ms           settlement timestamp in Unix milliseconds (integer, >= 0)
-- ARGV[4] = max_entries      soft cap on retained settled entries (integer, >= 0; 0 disables pruning);
--                            entries are only pruned when both cardinality > max_entries AND age > min_retention_ms
-- ARGV[5] = min_retention_ms minimum idempotency retention window in ms (integer, >= 0; takes precedence over max_entries)
-- Returns {applied, actual, spent, reserved} or redis.error_reply;
-- applied is 0 when the settle was already recorded.

local MAX_PRUNE_BATCH = 64

if not KEYS[6] or KEYS[6] == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local rid = ARGV[1]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local actual = tonumber(ARGV[2])

if actual == nil or actual < 0 or actual > 9007199254740991 or actual % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_ACTUAL')
end

local now_ms = tonumber(ARGV[3])
if now_ms == nil or now_ms < 0 or now_ms > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local max_entries = tonumber(ARGV[4]) or 0
if max_entries < 0 or max_entries > 9007199254740991 or max_entries % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local min_retention_ms = tonumber(ARGV[5]) or 0
if min_retention_ms < 0 or min_retention_ms > 9007199254740991 or min_retention_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local prior = tonumber(redis.call('HGET', KEYS[4], rid))
if prior ~= nil then
  -- Anchor an exact replay on this connection for WAITAOF.
  redis.call('HSET', KEYS[4], rid, string.format('%.0f', prior))
  local bud = redis.call('HMGET', KEYS[1], 'spent', 'reserved')
  return { 0, prior, tonumber(bud[1]) or 0, tonumber(bud[2]) or 0 }
end
local est = tonumber(redis.call('HGET', KEYS[2], rid))
if est == nil then
  return redis.error_reply('ERR_NO_RESERVATION')
end

local bud = redis.call('HMGET', KEYS[1], 'limit', 'spent', 'reserved')
local limit = tonumber(bud[1]) or 0
local spent = tonumber(bud[2]) or 0
local reserved = tonumber(bud[3]) or 0
if spent < 0 or actual > 9007199254740991 - spent then
  return redis.error_reply('ERR_BAD_ACTUAL')
end
local next_reserved = reserved - est
if next_reserved < 0 then
  next_reserved = 0
end
if actual > limit - spent - next_reserved then
  return redis.error_reply('ERR_BUDGET_EXCEEDED')
end
spent = spent + actual
reserved = next_reserved
redis.call('HSET', KEYS[1], 'spent', string.format('%.0f', spent), 'reserved', string.format('%.0f', reserved))
redis.call('HDEL', KEYS[2], rid)
redis.call('ZREM', KEYS[3], rid)
redis.call('ZREM', KEYS[5], rid)
redis.call('HSET', KEYS[4], rid, string.format('%.0f', actual))
local member = string.format('%016.0f', now_ms) .. ':' .. rid
redis.call('ZADD', KEYS[6], 0, member)

if max_entries > 0 then
  local total = redis.call('ZCARD', KEYS[6])
  local excess = total - max_entries
  if excess > 0 then
    local batch = excess
    if batch > MAX_PRUNE_BATCH then
      batch = MAX_PRUNE_BATCH
    end
    local cutoff = now_ms - min_retention_ms
    local candidates = redis.call('ZRANGE', KEYS[6], 0, batch - 1)
    local rem_idx = {}
    local rem_hash = {}
    for i = 1, #candidates do
      local m = candidates[i]
      local sep = string.find(m, ':', 1, true)
      if sep ~= nil then
        local ts = tonumber(string.sub(m, 1, sep - 1))
        local old_rid = string.sub(m, sep + 1)
        if ts ~= nil and ts < cutoff then
          rem_idx[#rem_idx + 1] = m
          if old_rid ~= '' then
            rem_hash[#rem_hash + 1] = old_rid
          end
        else
          break
        end
      end
    end
    if #rem_idx > 0 then
      redis.call('ZREM', KEYS[6], unpack(rem_idx))
    end
    if #rem_hash > 0 then
      redis.call('HDEL', KEYS[4], unpack(rem_hash))
    end
  end
end

return { 1, actual, spent, reserved }
