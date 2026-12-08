-- control_pool_sync_sys.lua — project System dispatch admission state into {pool:<pid>}:sys:<sid>.
--
-- Single slot: KEYS[1] = {pool:<pid>}:sys:<sid>
-- ARGV[1] = status
-- ARGV[2] = entity_rev (integer >= 1)
-- ARGV[3] = max_concurrency (integer >= 1)
-- ARGV[4] = cpu_millis (integer >= 1)
-- ARGV[5] = memory_bytes (integer >= 1)
-- ARGV[6] = disk_bytes (integer >= 0; empty means 0)
-- ARGV[7] = handoff mode count, then that many modes
-- next integer = isolation count, then that many classes
-- next integer = capability count, then that many capabilities
-- Returns 1 when applied, 0 when a newer projection already exists.

local status = ARGV[1]
local entity_rev = tonumber(ARGV[2])
local max_concurrency = tonumber(ARGV[3])
local cpu = tonumber(ARGV[4])
local mem = tonumber(ARGV[5])
local disk = tonumber(ARGV[6]) or 0
if not status or status == '' or not entity_rev or entity_rev < 1 or entity_rev % 1 ~= 0 or entity_rev > 9007199254740991
  or not max_concurrency or max_concurrency < 1 or max_concurrency % 1 ~= 0 or max_concurrency > 9007199254740991
  or not cpu or cpu < 1 or cpu % 1 ~= 0 or cpu > 9007199254740991
  or not mem or mem < 1 or mem % 1 ~= 0 or mem > 9007199254740991
  or disk < 0 or disk % 1 ~= 0 or disk > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local idx = 7
local function read_list()
  local n = tonumber(ARGV[idx])
  if not n or n < 0 or n % 1 ~= 0 or n > 9007199254740991 or #ARGV < idx + n then
    return nil
  end
  idx = idx + 1
  local out = {}
  for i = 1, n do
    local v = ARGV[idx]
    if type(v) ~= 'string' or v == '' then
      return nil
    end
    out[#out + 1] = v
    idx = idx + 1
  end
  return out
end
local modes = read_list()
local isolations = modes and read_list() or nil
local capabilities = isolations and read_list() or nil
if not modes or not isolations or not capabilities or idx ~= #ARGV + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local current_rev = tonumber(redis.call('HGET', KEYS[1], 'entity_rev')) or 0
if current_rev > entity_rev or (current_rev == entity_rev and status ~= 'decommissioned') then
  return 0
end

local fields = redis.call('HKEYS', KEYS[1])
local stale = {}
for _, field in ipairs(fields) do
  if field:sub(1, 3) == 'hm:' or field:sub(1, 4) == 'iso:' or field:sub(1, 4) == 'cap:' then
    stale[#stale + 1] = field
  end
end
if #stale > 0 then
  redis.call('HDEL', KEYS[1], unpack(stale))
end
redis.call('HSET', KEYS[1],
  'status', status,
  'entity_rev', string.format('%.0f', entity_rev),
  'max_concurrency', string.format('%.0f', max_concurrency),
  'capacity_cpu_millis', string.format('%.0f', cpu),
  'capacity_memory_bytes', string.format('%.0f', mem),
  'capacity_disk_bytes', string.format('%.0f', disk))
for _, mode in ipairs(modes) do
  redis.call('HSET', KEYS[1], 'hm:' .. mode, '1')
end
for _, isolation in ipairs(isolations) do
  redis.call('HSET', KEYS[1], 'iso:' .. isolation, '1')
end
for _, capability in ipairs(capabilities) do
  redis.call('HSET', KEYS[1], 'cap:' .. capability, '1')
end
return 1
