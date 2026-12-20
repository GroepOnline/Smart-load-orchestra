-- control_outbox_bridge.lua — atomically move pending outbox events into their same-slot stream.
--
-- Single slot: every key shares the shard hash tag.
-- KEYS[1] = shard outbox items hash
-- KEYS[2] = shard outbox pending zset
-- KEYS[3] = shard stream
-- KEYS[4] = shard stream metadata hash
-- ARGV[1] = now_ms
-- ARGV[2] = stream_max_len
-- ARGV[3] = event_count
-- ARGV[4 + i*2] = event_id_i
-- ARGV[5 + i*2] = event_type_i
-- The stored items payload is authoritative and is copied byte-for-byte into XADD.
-- Returns the number of newly bridged events. Events already absent from both
-- items and pending were bridged by a competing consumer and are skipped.

local now_ms = tonumber(ARGV[1])
local stream_max_len = tonumber(ARGV[2])
local count = tonumber(ARGV[3])
if not now_ms or now_ms < 0
  or not stream_max_len or stream_max_len < 1 or stream_max_len % 1 ~= 0
  or not count or count < 1 or count % 1 ~= 0
  or #ARGV ~= 3 + count * 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(s, suffix)
  if type(s) ~= 'string' or #s <= #suffix or string.sub(s, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(s, 1, #s - #suffix)
end

local base = strip_suffix(KEYS[4], ':stream_meta')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':items' or KEYS[2] ~= base .. ':pending' or KEYS[3] ~= base .. ':stream' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local events = {}
for i = 0, count - 1 do
  local at = 4 + i * 2
  local id = ARGV[at]
  local event_type = ARGV[at + 1]
  if not id or id == '' or not event_type or event_type == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  local stored = redis.call('HGET', KEYS[1], id)
  local pending = redis.call('ZSCORE', KEYS[2], id)
  if stored and pending then
    events[#events + 1] = {id = id, event_type = event_type, payload = stored}
  elseif stored == false and pending == false then
    -- A competing bridge already moved this event atomically. Skipping is
    -- idempotent; inconsistent half state remains fail-closed below.
  else
    return redis.error_reply('ERR_OUTBOX_INCONSISTENT')
  end
end

if #events == 0 then
  return 0
end

-- Validate the stream type before the first write; a wrong-type key must not
-- turn a multi-event batch into a partial bridge.
redis.call('XLEN', KEYS[3])

local last_ms = -1
local last_seq = -1
local last_id = redis.call('HGET', KEYS[4], 'last_id')
if last_id then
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

local bridged = 0
local max_len_arg = tostring(stream_max_len)
for _, event in ipairs(events) do
  if now_ms > last_ms then
    last_ms = now_ms
    last_seq = 0
  else
    last_seq = last_seq + 1
  end
  local stream_id = tostring(last_ms) .. '-' .. tostring(last_seq)
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', max_len_arg, stream_id,
    'event_id', event.id,
    'event_type', event.event_type,
    'payload', event.payload)
  redis.call('HSET', KEYS[4], 'last_id', stream_id)
  redis.call('ZREM', KEYS[2], event.id)
  redis.call('HDEL', KEYS[1], event.id)
  bridged = bridged + 1
end
return bridged
