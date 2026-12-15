-- heartbeat_system.lua — project a node heartbeat into the pool system hash.
--
-- Single slot: KEYS[1] = {pool:<pid>}:sys:<sid>
-- ARGV[1] = status
-- ARGV[2] = available_slots
-- ARGV[3] = cpu_millis
-- ARGV[4] = memory_bytes
-- ARGV[5] = heartbeat_ms
-- ARGV[6] = disk_bytes (optional, empty means absent)
-- Returns 1 or redis.error_reply.

local status = ARGV[1]
local slots = tonumber(ARGV[2])
local cpu = tonumber(ARGV[3])
local mem = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])
if not status or status == '' or not slots or slots < 0 or slots % 1 ~= 0
  or not cpu or cpu < 1 or cpu % 1 ~= 0 or not mem or mem < 1 or mem % 1 ~= 0
  or not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local disk = tonumber(ARGV[6])
if disk and (disk < 1 or disk % 1 ~= 0) then
  return redis.error_reply('ERR_BAD_INPUT')
end
redis.call('HSET', KEYS[1],
  'status', status,
  'available_slots', string.format('%.0f', slots),
  'cpu_millis', string.format('%.0f', cpu),
  'memory_bytes', string.format('%.0f', mem),
  'heartbeat_ms', string.format('%.0f', now_ms))
if disk then
  redis.call('HSET', KEYS[1], 'disk_bytes', string.format('%.0f', disk))
end
return 1
