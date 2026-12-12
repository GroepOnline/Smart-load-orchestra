-- control_job_admission_create.lua — atomically admit and create a Job entity.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag. Job entities
-- already live in this slot, so quota counters, queued supersession and
-- concurrency-holder release can move in the same Lua transition without
-- scanning or crossing slots.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:life:<id>
-- KEYS[6] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- KEYS[7+2*i] = superseded job entity key
-- KEYS[8+2*i] = superseded job concurrency key (or :conc:none)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = tenant_id
-- ARGV[5] = admission class: queued|active
-- ARGV[6] = max queued (0 = unlimited)
-- ARGV[7] = max active (0 = unlimited)
-- ARGV[8] = JSON array of supersede mutation objects (id/if_match/tenant_id/payload)
-- ARGV[9] = concurrency guard enabled: 1 or empty
-- Returns 1 (initial revision) or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local id = ARGV[2]
local payload = ARGV[3]
local tenant = ARGV[4]
local class = ARGV[5]
local max_queued = tonumber(ARGV[6])
local max_active = tonumber(ARGV[7])
local superseded_json = ARGV[8]
local concurrency_enabled = ARGV[9]
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not id or id == '' or not payload or payload == '' or not tenant or tenant == '' or
  (class ~= 'queued' and class ~= 'active') or
  not max_queued or max_queued < 0 or max_queued % 1 ~= 0 or
  not max_active or max_active < 0 or max_active % 1 ~= 0 or
  not superseded_json or superseded_json == '' or
  (concurrency_enabled ~= '' and concurrency_enabled ~= '1') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local ok_superseded, superseded = pcall(cjson.decode, superseded_json)
if not ok_superseded or type(superseded) ~= 'table' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local superseded_count = #superseded
if #KEYS ~= 6 + superseded_count * 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local function decode_payload(raw)
  if type(raw) ~= 'string' or raw == '' then
    return nil
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' then
    return nil
  end
  return decoded
end

local function concurrency_identity(decoded)
  if type(decoded) ~= 'table' then
    return nil, nil, nil
  end
  local impact = decoded.impact
  if type(impact) ~= 'table' then
    return nil, nil, nil
  end
  local source = impact.source_event
  if type(source) ~= 'table' then
    return impact.repo, nil, nil
  end
  local concurrency = source.concurrency
  if type(concurrency) ~= 'table' then
    return impact.repo, nil, nil
  end
  return impact.repo, concurrency.group, concurrency.cancel_in_progress
end

local base = strip_suffix(KEYS[2], ':idx')
local conc_prefix = base and (base .. ':conc:') or ''
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or KEYS[5] ~= base .. ':life:' .. id or
  (concurrency_enabled == '' and KEYS[6] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[6] == base .. ':conc:none' or string.sub(KEYS[6], 1, #conc_prefix) ~= conc_prefix)) then
  return redis.error_reply('ERR_BAD_INPUT')
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local mutations = {}
local seen_superseded = {}
for i = 1, superseded_count do
  local mutation = superseded[i]
  if type(mutation) ~= 'table' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  local sup_id = mutation.id
  local sup_if_match = tonumber(mutation.if_match)
  local sup_tenant = mutation.tenant_id
  local sup_payload = mutation.payload
  if type(sup_id) ~= 'string' or sup_id == '' or sup_id == id or seen_superseded[sup_id] or
    not sup_if_match or sup_if_match < 1 or sup_if_match % 1 ~= 0 or sup_if_match > 9007199254740990 or
    type(sup_tenant) ~= 'string' or sup_tenant ~= tenant or
    type(sup_payload) ~= 'string' or sup_payload == '' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen_superseded[sup_id] = true

  local ent_key = KEYS[5 + i * 2]
  local conc_key = KEYS[6 + i * 2]
  if ent_key ~= base .. ':ent:' .. sup_id or
    (conc_key ~= base .. ':conc:none' and string.sub(conc_key, 1, #conc_prefix) ~= conc_prefix) then
    return redis.error_reply('ERR_BAD_INPUT')
  end

  local current_rev = redis.call('HGET', KEYS[5 + i * 2], 'rev')
  if current_rev == false then
    return redis.error_reply('ERR_NOT_FOUND')
  end
  if tonumber(current_rev) ~= sup_if_match then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
  local old_payload = redis.call('HGET', KEYS[5 + i * 2], 'payload')
  local old_decoded = decode_payload(old_payload)
  local new_decoded = decode_payload(sup_payload)
  if not old_decoded or not new_decoded or
    old_decoded.id ~= sup_id or old_decoded.tenant_id ~= tenant or old_decoded.state ~= 'queued' or
    new_decoded.id ~= sup_id or new_decoded.tenant_id ~= tenant or new_decoded.state ~= 'cancelled' or
    new_decoded.revision ~= sup_if_match + 1 then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
  local old_repo, old_group, old_cancel = concurrency_identity(old_decoded)
  local new_repo, new_group, new_cancel = concurrency_identity(new_decoded)
  if old_repo ~= new_repo or old_group ~= new_group or old_cancel ~= new_cancel then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
  mutations[i] = {
    id = sup_id,
    if_match = sup_if_match,
    payload = sup_payload,
    ent_key = ent_key,
    conc_key = conc_key,
  }
end

local tenant_key = cjson.encode(tenant)
local member_key = tenant_key .. ':' .. id
local queued = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':queued')) or 0
local active = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':active')) or 0
local effective_queued = queued - superseded_count
if effective_queued < 0 then
  effective_queued = 0
end
if max_active > 0 and active >= max_active then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end
if class == 'queued' and max_queued > 0 and effective_queued + 1 > max_queued then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end

if concurrency_enabled == '1' then
  local holder = redis.call('HGET', KEYS[6], 'holder')
  if holder and holder ~= id then
    local holder_released = false
    for i = 1, superseded_count do
      local mutation = mutations[i]
      if mutation.conc_key == KEYS[6] and mutation.id == holder then
        holder_released = true
        break
      end
    end
    if not holder_released then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
  end
end

for i = 1, superseded_count do
  local mutation = mutations[i]
  local sup_tenant_key = tenant_key
  local sup_member_key = sup_tenant_key .. ':' .. mutation.id
  redis.call('HSET', KEYS[5 + i * 2],
    'rev', mutation.if_match + 1,
    'payload', mutation.payload,
    'updated_ms', now_ms)
  local queued_count = tonumber(redis.call('HGET', KEYS[3], sup_tenant_key .. ':queued')) or 0
  if queued_count > 0 then
    redis.call('HSET', KEYS[3], sup_tenant_key .. ':queued', string.format('%.0f', queued_count - 1))
  end
  redis.call('HDEL', KEYS[4], sup_member_key)
  if mutation.conc_key ~= base .. ':conc:none' and redis.call('HGET', KEYS[6 + i * 2], 'holder') == mutation.id then
    redis.call('DEL', KEYS[6 + i * 2])
  end
end

local generation = redis.call('HINCRBY', KEYS[5], 'value', 1)
redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'generation', generation,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
redis.call('HINCRBY', KEYS[3], tenant_key .. ':' .. class, 1)
redis.call('HSET', KEYS[4], member_key, class)
if concurrency_enabled == '1' then
  redis.call('HSET', KEYS[6], 'holder', id)
end
return 1
