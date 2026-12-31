-- control_job_batch_admission.lua — atomically admit a batch of queued Jobs
-- under tenant quota counters, creating all entities, secondary indexes, and
-- reverse dependency edges in a single {tenant:ctl-job} slot transition.
--
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:adm
-- KEYS[3] = {tenant:ctl-job}:adm_members
-- KEYS[4] = {tenant:ctl-job}:idx:deps_waiting
-- For each item i in 1..N (stride 8, starting at offset 4):
--   KEYS[4 + (i-1)*8 + 1] = {tenant:ctl-job}:ent:<id>
--   KEYS[4 + (i-1)*8 + 2] = {tenant:ctl-job}:life:<id>
--   KEYS[4 + (i-1)*8 + 3] = {tenant:ctl-job}:idx:pr:<sha256> (or :idx:pr:none)
--   KEYS[4 + (i-1)*8 + 4] = {tenant:ctl-job}:idx:dedupe:<sha256> (or :idx:dedupe:none)
--   KEYS[4 + (i-1)*8 + 5] = {tenant:ctl-job}:idx:state:queued (or :idx:state:none)
--   KEYS[4 + (i-1)*8 + 6] = {tenant:ctl-job}:idx:tenant:<sha256> (or :idx:tenant:none)
--   KEYS[4 + (i-1)*8 + 7] = {tenant:ctl-job}:idx:repo:<repo_id> (or :idx:repo:none)
--   KEYS[4 + (i-1)*8 + 8] = {tenant:ctl-job}:idx:pool:<sha256> (or :idx:pool:none)
-- Following the N*8 item keys are M unique {tenant:ctl-job}:dep:down:<upstream_id> keys
-- followed by M matching {tenant:ctl-job}:dep:lineage:<upstream_id> keys.
-- When ARGV[6] is present (non-empty matrix_groups JSON), KEYS also ends with:
--   {tenant:ctl-job}:idx:matrix_active followed by G {tenant:ctl-job}:matrix:<group_id> keys.
-- ARGV[1] = now_ms
-- ARGV[2] = tenant_id
-- ARGV[3] = max_queued (0 = unlimited)
-- ARGV[4] = max_active (0 = unlimited)
-- ARGV[5] = JSON array of item objects (id, payload, dep_keys:[1..M])
-- ARGV[6] = optional JSON array of matrix group descriptors
-- Returns N (count of admitted jobs) or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local tenant = ARGV[2]
local max_queued = tonumber(ARGV[3])
local max_active = tonumber(ARGV[4])
local items_json = ARGV[5]
local matrix_json = ARGV[6]

if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  type(tenant) ~= 'string' or tenant == '' or
  not max_queued or max_queued < 0 or max_queued % 1 ~= 0 or
  not max_active or max_active < 0 or max_active % 1 ~= 0 or
  type(items_json) ~= 'string' or items_json == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[2] ~= base .. ':adm' or
  KEYS[3] ~= base .. ':adm_members' or
  KEYS[4] ~= base .. ':idx:deps_waiting' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local ok_items, items = pcall(cjson.decode, items_json)
if not ok_items or type(items) ~= 'table' or #items < 1 or #items > 64 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local matrix_groups = {}
local matrix_key_tail = 0
if matrix_json ~= nil and matrix_json ~= '' then
  local ok_mg, parsed_mg = pcall(cjson.decode, matrix_json)
  if not ok_mg or type(parsed_mg) ~= 'table' or #parsed_mg < 1 or #parsed_mg > 64 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  matrix_groups = parsed_mg
  matrix_key_tail = 1 + #matrix_groups
end

local n = #items
local dep_offset = 4 + n * 8
if #KEYS < dep_offset + matrix_key_tail then
  return redis.error_reply('ERR_BAD_INPUT')
end
local dep_tail = #KEYS - dep_offset - matrix_key_tail
if dep_tail % 2 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local dep_count = dep_tail / 2
local lineage_offset = dep_offset + dep_count
local matrix_offset = lineage_offset + dep_count
local down_prefix = base .. ':dep:down:'
local lineage_prefix = base .. ':dep:lineage:'
for j = 1, dep_count do
  local dk = KEYS[dep_offset + j]
  local lk = KEYS[lineage_offset + j]
  if string.sub(dk, 1, #down_prefix) ~= down_prefix or #dk <= #down_prefix then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  local up_id = string.sub(dk, #down_prefix + 1)
  if lk ~= lineage_prefix .. up_id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

if #matrix_groups > 0 then
  if KEYS[matrix_offset + 1] ~= base .. ':idx:matrix_active' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  local seen_groups = {}
  for g = 1, #matrix_groups do
    local grp = matrix_groups[g]
    if type(grp) ~= 'table' or type(grp.group_id) ~= 'string' or grp.group_id == '' or
      seen_groups[grp.group_id] or type(grp.members) ~= 'table' or #grp.members < 1 or
      type(grp.active) ~= 'table' or type(grp.pending) ~= 'table' or
      type(grp.max_parallel) ~= 'number' or grp.max_parallel < 0 or grp.max_parallel % 1 ~= 0 or
      (grp.fail_fast ~= 0 and grp.fail_fast ~= 1) then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    seen_groups[grp.group_id] = true
    if KEYS[matrix_offset + 1 + g] ~= base .. ':matrix:' .. grp.group_id then
      return redis.error_reply('ERR_BAD_INPUT')
    end
  end
end

local seen = {}
for i = 1, n do
  local item = items[i]
  if type(item) ~= 'table' or type(item.id) ~= 'string' or item.id == '' or
    type(item.payload) ~= 'string' or item.payload == '' or seen[item.id] then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen[item.id] = true
  local kbase = 4 + (i - 1) * 8
  if KEYS[kbase + 1] ~= base .. ':ent:' .. item.id or
    KEYS[kbase + 2] ~= base .. ':life:' .. item.id then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  if item.dep_keys ~= nil then
    if type(item.dep_keys) ~= 'table' then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    for _, idx in ipairs(item.dep_keys) do
      if type(idx) ~= 'number' or idx < 1 or idx > dep_count or idx % 1 ~= 0 then
        return redis.error_reply('ERR_BAD_INPUT')
      end
    end
  end
  if redis.call('EXISTS', KEYS[kbase + 1]) == 1 then
    return redis.error_reply('ERR_ALREADY_EXISTS')
  end
end

local tenant_key = cjson.encode(tenant)
local queued = tonumber(redis.call('HGET', KEYS[2], tenant_key .. ':queued')) or 0
local active = tonumber(redis.call('HGET', KEYS[2], tenant_key .. ':active')) or 0
if max_active > 0 and active >= max_active then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end
if max_queued > 0 and queued + n > max_queued then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end

for i = 1, n do
  local item = items[i]
  local id = item.id
  local kbase = 4 + (i - 1) * 8
  local generation = redis.call('HINCRBY', KEYS[kbase + 2], 'value', 1)
  redis.call('HSET', KEYS[kbase + 1],
    'id', id,
    'rev', 1,
    'generation', generation,
    'payload', item.payload,
    'created_ms', now_ms,
    'updated_ms', now_ms)
  redis.call('ZADD', KEYS[1], 0, id)
  redis.call('HSET', KEYS[3], tenant_key .. ':' .. id, 'queued')

  if KEYS[kbase + 3] ~= base .. ':idx:pr:none' then
    redis.call('ZADD', KEYS[kbase + 3], 0, id)
  end
  if KEYS[kbase + 4] ~= base .. ':idx:dedupe:none' then
    redis.call('ZADD', KEYS[kbase + 4], 0, id)
  end
  if KEYS[kbase + 5] ~= base .. ':idx:state:none' then
    redis.call('ZADD', KEYS[kbase + 5], 0, id)
  end
  if KEYS[kbase + 6] ~= base .. ':idx:tenant:none' then
    redis.call('ZADD', KEYS[kbase + 6], 0, id)
  end
  if KEYS[kbase + 7] ~= base .. ':idx:repo:none' then
    redis.call('ZADD', KEYS[kbase + 7], 0, id)
  end
  if KEYS[kbase + 8] ~= base .. ':idx:pool:none' then
    redis.call('ZADD', KEYS[kbase + 8], 0, id)
  end
  if item.dep_keys ~= nil and #item.dep_keys > 0 then
    redis.call('ZADD', KEYS[4], 0, id)
    for _, idx in ipairs(item.dep_keys) do
      redis.call('ZADD', KEYS[dep_offset + idx], 0, id)
      redis.call('ZADD', KEYS[lineage_offset + idx], 0, id)
    end
  end
end

redis.call('HINCRBY', KEYS[2], tenant_key .. ':queued', n)

if #matrix_groups > 0 then
  local function encode_id_list(list)
    if #list == 0 then
      return '[]'
    end
    return cjson.encode(list)
  end
  for g = 1, #matrix_groups do
    local grp = matrix_groups[g]
    redis.call('HSET', KEYS[matrix_offset + 1 + g],
      'members', encode_id_list(grp.members),
      'fail_fast', tostring(grp.fail_fast),
      'max_parallel', string.format('%.0f', grp.max_parallel),
      'active', encode_id_list(grp.active),
      'pending', encode_id_list(grp.pending))
    if grp.fail_fast == 1 or grp.max_parallel > 0 then
      redis.call('ZADD', KEYS[matrix_offset + 1], 0, grp.group_id)
    end
  end
end

return n
