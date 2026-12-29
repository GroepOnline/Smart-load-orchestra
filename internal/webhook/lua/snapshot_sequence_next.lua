-- snapshot_sequence_next.lua — atomically allocate a strictly monotonic snapshot sequence_id.
--
-- Single slot: KEYS[1] = {tenant:snapshot}:seq:<provider>:<scope_key>
-- ARGV[1] = now_ms (positive integer <= 9007199254740991)
-- Returns the allocated sequence_id = max(last_seq + 1, now_ms).

local now_ms = tonumber(ARGV[1])
if not now_ms or now_ms < 1 or now_ms > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('GET', KEYS[1])
local last_seq = 0
if raw then
  last_seq = tonumber(raw)
  if not last_seq or last_seq < 0 or last_seq % 1 ~= 0 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

if last_seq >= 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local next_seq = now_ms
if next_seq <= last_seq then
  next_seq = last_seq + 1
end

redis.call('SET', KEYS[1], tostring(next_seq))
return next_seq
