-- offer_attempt.lua — atomically validate admission and create an offered attempt.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:ctr        hash: seq (fence generation), inflight
-- KEYS[2] = {pool:<pid>}:sys:<sid>  hash: status and dispatch projection
-- KEYS[3] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, job, ...
-- KEYS[4] = {pool:<pid>}:leases          zset: attempt_id -> lease_exp_ms
-- KEYS[5] = {pool:<pid>}:sys:<sid>:offers zset: attempt_id -> lease_exp_ms
-- KEYS[6] = {pool:<pid>}:sys:<sid>:leases zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms         caller-supplied deterministic clock (no Lua TIME)
-- ARGV[2] = lease_exp_ms   exact accept-lease deadline from the deadline owner
-- ARGV[3] = sys_id         selected system
-- ARGV[4] = attempt_id     new attempt id
-- ARGV[5] = job_id         owning job id
-- ARGV[6] = handoff_mode   attempt handoff mode
-- ARGV[7] = isolation      isolation class
-- ARGV[8] = estimated_units positive integer estimate
-- ARGV[9] = cpu_millis     positive integer demand
-- ARGV[10] = memory_bytes  positive integer demand
-- ARGV[11] = disk_bytes    non-negative integer demand
-- ARGV[12] = capability_count
-- ARGV[13...(12 + capability_count)] = required capabilities
-- ARGV[13 + capability_count] = original budget ID (empty if unbudgeted)
-- ARGV[14 + capability_count] = optional ILB policy_role (empty if unset)
-- ARGV[15 + capability_count] = optional ILB policy_digest (empty if unset)
-- ARGV[16 + capability_count] = optional ILB policy_epoch (non-negative integer, 0 if unset)
-- accept_lease_exp is immutable recovery metadata; lease_exp is the mutable active lease.
-- Returns {sys_id, fence_token, lease_exp_ms} or redis.error_reply. A replay
-- of the same attempt/job returns the stored placement without a second mutation.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local input_lease_exp = tonumber(ARGV[2])
if not input_lease_exp or input_lease_exp % 1 ~= 0 or input_lease_exp > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local sys_id = ARGV[3]
local aid = ARGV[4]
local job_id = ARGV[5]
local kind = ARGV[6]
local isolation = ARGV[7]
local estimated = tonumber(ARGV[8])
local cpu_need = tonumber(ARGV[9])
local mem_need = tonumber(ARGV[10])
local disk_need = tonumber(ARGV[11])
local cap_count = tonumber(ARGV[12])
if not estimated or estimated < 1 or estimated % 1 ~= 0 or estimated > 9007199254740991
  or not cpu_need or cpu_need < 1 or cpu_need % 1 ~= 0 or cpu_need > 9007199254740991
  or not mem_need or mem_need < 1 or mem_need % 1 ~= 0 or mem_need > 9007199254740991
  or not disk_need or disk_need < 0 or disk_need % 1 ~= 0 or disk_need > 9007199254740991
  or not cap_count or cap_count < 0 or cap_count % 1 ~= 0
  or (#ARGV ~= 13 + cap_count and #ARGV ~= 16 + cap_count) then
  return redis.error_reply('ERR_BAD_INPUT')
end
local policy_role = ''
local policy_digest = ''
local policy_epoch = 0
if #ARGV == 16 + cap_count then
  policy_role = ARGV[14 + cap_count]
  policy_digest = ARGV[15 + cap_count]
  policy_epoch = tonumber(ARGV[16 + cap_count])
  if not policy_epoch or policy_epoch < 0 or policy_epoch % 1 ~= 0 or policy_epoch > 9007199254740991 then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local base = strip_suffix(KEYS[1], ':ctr')
if #KEYS ~= 6 or not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or job_id == '' or kind == '' or isolation == ''
  or KEYS[2] ~= base .. ':sys:' .. sys_id or KEYS[3] ~= base .. ':att:' .. aid
  or KEYS[4] ~= base .. ':leases' or KEYS[5] ~= base .. ':sys:' .. sys_id .. ':offers'
  or KEYS[6] ~= base .. ':sys:' .. sys_id .. ':leases' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local att_state = redis.call('HGET', KEYS[3], 'state')
if att_state ~= false then
  if redis.call('HGET', KEYS[3], 'job') ~= job_id then
    return redis.error_reply('ERR_ATTEMPT_CONFLICT')
  end
  local assigned = redis.call('HGET', KEYS[3], 'sys')
  local existing_fence = tonumber(redis.call('HGET', KEYS[3], 'fence'))
  local accept_exp_raw = redis.call('HGET', KEYS[3], 'accept_lease_exp')
  local lease_exp_raw = redis.call('HGET', KEYS[3], 'lease_exp')
  local existing_lease_exp = tonumber(lease_exp_raw)
  local existing_exp
  if accept_exp_raw ~= false then
    existing_exp = tonumber(accept_exp_raw)
  else
    existing_exp = existing_lease_exp
  end
  if not assigned or assigned == '' or not existing_fence or existing_fence < 1 or not existing_exp then
    return redis.error_reply('ERR_ATTEMPT_CONFLICT')
  end
  if att_state == 'offered' and assigned == sys_id then
    redis.call('ZADD', KEYS[5], existing_lease_exp or existing_exp, aid)
    redis.call('ZADD', KEYS[6], existing_lease_exp or existing_exp, aid)
  end
  if policy_role ~= '' and policy_digest ~= '' then
    local existing_digest = redis.call('HGET', KEYS[3], 'policy_digest')
    if existing_digest == false or existing_digest == '' then
      redis.call('HSET', KEYS[3],
        'policy_role', policy_role,
        'policy_digest', policy_digest,
        'policy_epoch', string.format('%.0f', policy_epoch))
    end
  end
  return { assigned, existing_fence, existing_exp }
end

local pending_cancel_job = redis.call('HGET', KEYS[3], 'job')
if pending_cancel_job ~= false and pending_cancel_job ~= job_id then
  return redis.error_reply('ERR_ATTEMPT_CONFLICT')
end
if input_lease_exp <= now_ms then
  return redis.error_reply('ERR_BAD_INPUT')
end

local sys = redis.call('HMGET', KEYS[2], 'status', 'max_concurrency', 'available_slots', 'cpu_millis', 'memory_bytes', 'disk_bytes', 'capacity_cpu_millis', 'capacity_memory_bytes', 'capacity_disk_bytes')
if sys[1] ~= 'online' then
  return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
end
if redis.call('HGET', KEYS[2], 'hm:' .. kind) ~= '1' or redis.call('HGET', KEYS[2], 'iso:' .. isolation) ~= '1' then
  return redis.error_reply('ERR_SYSTEM_NOT_ELIGIBLE')
end
for i = 1, cap_count do
  local capability = ARGV[12 + i]
  if capability == '' or redis.call('HGET', KEYS[2], 'cap:' .. capability) ~= '1' then
    return redis.error_reply('ERR_SYSTEM_NOT_ELIGIBLE')
  end
end
local max_concurrency = tonumber(sys[2])
local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. sys_id)) or 0
if not max_concurrency or max_concurrency < 1 or reserved_slots < 0 or reserved_slots >= max_concurrency then
  return redis.error_reply('ERR_SYSTEM_AT_CAPACITY')
end
local available_slots = tonumber(sys[3])
if available_slots and available_slots < 1 then
  return redis.error_reply('ERR_SYSTEM_AT_CAPACITY')
end
local cpu_capacity = tonumber(sys[7]) or 0
local mem_capacity = tonumber(sys[8]) or 0
local disk_capacity = tonumber(sys[9]) or 0
if cpu_capacity < cpu_need or mem_capacity < mem_need or disk_capacity < disk_need then
  return redis.error_reply('ERR_SYSTEM_NOT_ELIGIBLE')
end
local cpu_available = tonumber(sys[4])
local mem_available = tonumber(sys[5])
local disk_available = tonumber(sys[6])
if (cpu_available and cpu_available < cpu_need) or (mem_available and mem_available < mem_need) or (disk_available and disk_available < disk_need) then
  return redis.error_reply('ERR_SYSTEM_AT_CAPACITY')
end

redis.call('HINCRBY', KEYS[1], 'seq', 1)
local fence = tonumber(redis.call('HGET', KEYS[1], 'seq'))
local lease_exp = input_lease_exp
redis.call('HSET', KEYS[3],
  'state', 'offered',
  'kind', kind,
  'sys', sys_id,
  'job', job_id,
  'budget_id', ARGV[13 + cap_count],
  'isolation', isolation,
  'estimated_units', string.format('%.0f', estimated),
  'revision', 0,
  'created_ms', string.format('%.0f', now_ms),
  'updated_ms', string.format('%.0f', now_ms),
  'fence', string.format('%.0f', fence),
  'lease_exp', string.format('%.0f', lease_exp),
  'accept_lease_exp', string.format('%.0f', lease_exp),
  'capacity_reserved', '1')
if policy_role ~= '' and policy_digest ~= '' then
  redis.call('HSET', KEYS[3],
    'policy_role', policy_role,
    'policy_digest', policy_digest,
    'policy_epoch', string.format('%.0f', policy_epoch))
end
redis.call('ZADD', KEYS[4], lease_exp, aid)
redis.call('ZADD', KEYS[5], lease_exp, aid)
redis.call('ZADD', KEYS[6], lease_exp, aid)
redis.call('HINCRBY', KEYS[1], 'reserved:' .. sys_id, 1)
return { sys_id, fence, lease_exp }
