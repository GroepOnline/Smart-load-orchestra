-- heartbeat_system.lua — project a node heartbeat into the pool system hash.
--
-- Single slot: KEYS[1] = {pool:<pid>}:sys:<sid>
-- ARGV[1] = status
-- ARGV[2] = available_slots
-- ARGV[3] = cpu_millis
-- ARGV[4] = memory_bytes
-- ARGV[5] = heartbeat_ms
-- ARGV[6] = disk_bytes (optional, empty means absent)
-- ARGV[7] = psi_cpu_avg10_micro (optional, 0..100000000; all-or-none with ARGV[8..10])
-- ARGV[8] = psi_memory_avg10_micro (optional, 0..100000000)
-- ARGV[9] = psi_io_avg10_micro (optional, 0..100000000)
-- ARGV[10] = psi_as_of_ms (optional, 1..9007199254740991)
-- ARGV[11] = cached_image_digests (optional, comma-separated sha256 digests; empty clears field)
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

local psi_cpu_raw = ARGV[7] or ''
local psi_mem_raw = ARGV[8] or ''
local psi_io_raw = ARGV[9] or ''
local psi_as_of_raw = ARGV[10] or ''
local has_any_psi = psi_cpu_raw ~= '' or psi_mem_raw ~= '' or psi_io_raw ~= '' or psi_as_of_raw ~= ''
local psi_cpu, psi_mem, psi_io, psi_as_of
if has_any_psi then
  if psi_cpu_raw == '' or psi_mem_raw == '' or psi_io_raw == '' or psi_as_of_raw == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  psi_cpu = tonumber(psi_cpu_raw)
  psi_mem = tonumber(psi_mem_raw)
  psi_io = tonumber(psi_io_raw)
  psi_as_of = tonumber(psi_as_of_raw)
  if not psi_cpu or psi_cpu < 0 or psi_cpu > 100000000 or psi_cpu % 1 ~= 0
    or not psi_mem or psi_mem < 0 or psi_mem > 100000000 or psi_mem % 1 ~= 0
    or not psi_io or psi_io < 0 or psi_io > 100000000 or psi_io % 1 ~= 0
    or not psi_as_of or psi_as_of < 1 or psi_as_of > 9007199254740991 or psi_as_of % 1 ~= 0 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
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
if has_any_psi then
  redis.call('HSET', KEYS[1],
    'psi_cpu_avg10_micro', string.format('%.0f', psi_cpu),
    'psi_memory_avg10_micro', string.format('%.0f', psi_mem),
    'psi_io_avg10_micro', string.format('%.0f', psi_io),
    'psi_as_of_ms', string.format('%.0f', psi_as_of))
else
  redis.call('HDEL', KEYS[1],
    'psi_cpu_avg10_micro',
    'psi_memory_avg10_micro',
    'psi_io_avg10_micro',
    'psi_as_of_ms')
end
local cached_images = ARGV[11] or ''
if cached_images ~= '' then
  redis.call('HSET', KEYS[1], 'cached_image_digests', cached_images)
else
  redis.call('HDEL', KEYS[1], 'cached_image_digests')
end
return 1
