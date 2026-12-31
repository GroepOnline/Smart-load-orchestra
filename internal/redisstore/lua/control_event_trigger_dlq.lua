-- control_event_trigger_dlq.lua — atomically acknowledge a poison stream entry
-- and persist it to the same-slot trigger dead-letter stream.
--
-- Single slot: every key shares the {ev:<shard>} hash tag.
-- KEYS[1] = shard stream ("{ev:<shard>}:stream")
-- KEYS[2] = shard trigger DLQ stream ("{ev:<shard>}:trigger_dlq")
-- ARGV[1] = now_ms
-- ARGV[2] = group
-- ARGV[3] = message_id
-- ARGV[4] = dlq_max_len
-- ARGV[5] = event_id
-- ARGV[6] = event_type
-- ARGV[7] = payload
-- ARGV[8] = reason
-- ARGV[9] = delivery_count
--
-- Returns the new DLQ stream ID, or "" if the entry was already acknowledged by
-- another consumer (idempotent skip).

local now_ms = tonumber(ARGV[1])
local group = ARGV[2]
local message_id = ARGV[3]
local dlq_max_len = tonumber(ARGV[4])
local event_id = ARGV[5] or ''
local event_type = ARGV[6] or ''
local payload = ARGV[7] or ''
local reason = ARGV[8] or ''
local delivery_count = tonumber(ARGV[9])

if not now_ms or now_ms < 0
  or not group or group == ''
  or not message_id or message_id == ''
  or not dlq_max_len or dlq_max_len < 1 or dlq_max_len % 1 ~= 0
  or not delivery_count or delivery_count < 1 or delivery_count % 1 ~= 0
  or #ARGV ~= 9 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':stream')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] ~= base .. ':trigger_dlq' then
  return redis.error_reply('ERR_BAD_INPUT')
end

-- Validate both keys are streams before mutating so a wrong-type DLQ key
-- cannot acknowledge the source entry without persisting the dead letter.
redis.call('XLEN', KEYS[1])
redis.call('XLEN', KEYS[2])

local acked = redis.call('XACK', KEYS[1], group, message_id)
if acked == 0 then
  return ''
end

local last_ms = -1
local last_seq = -1
local tail = redis.call('XREVRANGE', KEYS[2], '+', '-', 'COUNT', 1)
if tail and #tail > 0 then
  local last_id = tail[1][1]
  local sep = string.find(last_id, '-', 1, true)
  if not sep then
    return redis.error_reply('ERR_OUTBOX_INCONSISTENT')
  end
  last_ms = tonumber(string.sub(last_id, 1, sep - 1))
  last_seq = tonumber(string.sub(last_id, sep + 1))
  if not last_ms or not last_seq or last_ms < 0 or last_seq < 0 then
    return redis.error_reply('ERR_OUTBOX_INCONSISTENT')
  end
end

if now_ms > last_ms then
  last_ms = now_ms
  last_seq = 0
else
  last_seq = last_seq + 1
end

local dlq_id = tostring(last_ms) .. '-' .. tostring(last_seq)
redis.call('XADD', KEYS[2], 'MAXLEN', '~', tostring(dlq_max_len), dlq_id,
  'source_message_id', message_id,
  'group', group,
  'event_id', event_id,
  'event_type', event_type,
  'payload', payload,
  'reason', reason,
  'delivery_count', tostring(delivery_count),
  'dead_lettered_at_ms', tostring(now_ms))

return dlq_id
