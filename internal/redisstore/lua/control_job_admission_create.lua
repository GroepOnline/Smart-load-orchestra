-- control_job_admission_create.lua — atomically admit and create a Job entity.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag. Job entities
-- already live in this slot, so quota counters, queued supersession and
-- workflow-concurrency occupancy can move in the same Lua transition without
-- scanning or crossing slots.
-- KEYS[1] = {tenant:ctl-job}:ent:<id>
-- KEYS[2] = {tenant:ctl-job}:idx
-- KEYS[3] = {tenant:ctl-job}:adm
-- KEYS[4] = {tenant:ctl-job}:adm_members
-- KEYS[5] = {tenant:ctl-job}:life:<id>
-- KEYS[6] = {tenant:ctl-job}:conc:<sha256> (or :conc:none when unused)
-- KEYS[7] = {tenant:ctl-job}:idx:conc_queued
-- KEYS[8] = {tenant:ctl-job}:idx:pr:<sha256> (or :idx:pr:none when unused)
-- KEYS[9] = {tenant:ctl-job}:idx:dedupe:<sha256> (or :idx:dedupe:none when unused)
-- KEYS[10] = {tenant:ctl-job}:idx:state:<state> (or :idx:state:none)
-- KEYS[11] = {tenant:ctl-job}:idx:tenant:<sha256> (or :idx:tenant:none)
-- KEYS[12] = {tenant:ctl-job}:idx:repo:<repository_id> (or :idx:repo:none)
-- KEYS[13] = {tenant:ctl-job}:idx:pool:<sha256> (or :idx:pool:none)
-- KEYS[14] = {tenant:ctl-job}:idx:state:cancelled
-- KEYS[10+5*i] = superseded job entity key
-- KEYS[11+5*i] = superseded job concurrency key (or :conc:none)
-- KEYS[12+5*i] = superseded job PR index key (or :idx:pr:none)
-- KEYS[13+5*i] = superseded job dedupe index key (or :idx:dedupe:none)
-- KEYS[14+5*i] = superseded job old state index key (or :idx:state:none)
-- KEYS[#KEYS] = {tenant:ctl-job}:pr-cancel:<sha256> (or :pr-cancel:none when unused)
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = tenant_id
-- ARGV[5] = admission class: queued|active
-- ARGV[6] = max queued (0 = unlimited)
-- ARGV[7] = max active (0 = unlimited)
-- ARGV[8] = JSON array of supersede mutation objects (id/if_match/tenant_id/payload/conc_group_member)
-- ARGV[9] = concurrency guard enabled: 1 or empty
-- ARGV[10] = concurrency group member (<repository_id>:<lower(group)>) or empty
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
local conc_group_member = ARGV[10]
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 or
  not id or id == '' or not payload or payload == '' or not tenant or tenant == '' or
  (class ~= 'queued' and class ~= 'active') or
  not max_queued or max_queued < 0 or max_queued % 1 ~= 0 or
  not max_active or max_active < 0 or max_active % 1 ~= 0 or
  not superseded_json or superseded_json == '' or
  (concurrency_enabled ~= '' and concurrency_enabled ~= '1') or
  type(conc_group_member) ~= 'string' or
  (concurrency_enabled == '' and conc_group_member ~= '') or
  (concurrency_enabled == '1' and conc_group_member == '') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local ok_superseded, superseded = pcall(cjson.decode, superseded_json)
if not ok_superseded or type(superseded) ~= 'table' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local superseded_count = #superseded
if #KEYS ~= 15 + superseded_count * 5 then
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

local function valid_exact_repository_id(repository_id)
  return type(repository_id) == 'number' and repository_id >= 1 and repository_id % 1 == 0 and
    repository_id <= 9007199254740991
end

local function valid_workflow_concurrency_group(group)
  if type(group) ~= 'string' or group == '' or #group > 256 then
    return false
  end
  if string.byte(group, 1) == 32 or string.byte(group, #group) == 32 then
    return false
  end
  for i = 1, #group do
    local byte = string.byte(group, i)
    if byte < 32 or byte > 126 then
      return false
    end
  end
  return true
end

local function concurrency_identity(decoded)
  local identity = {
    has_concurrency = false,
    valid = true,
    repository_key = nil,
    repository_id = nil,
    group = nil,
    cancel_in_progress = nil,
  }
  if type(decoded) ~= 'table' or type(decoded.impact) ~= 'table' then
    return identity
  end
  local impact = decoded.impact
  if impact.repository_id ~= nil and not valid_exact_repository_id(impact.repository_id) then
    identity.valid = false
  end
  if valid_exact_repository_id(impact.repository_id) then
    identity.repository_key = 'repository-id:' .. string.format('%.0f', impact.repository_id)
  elseif type(impact.repo) == 'string' then
    identity.repository_key = 'repository-name:' .. impact.repo
  else
    identity.valid = false
  end
  local source = impact.source_event
  if type(source) ~= 'table' or type(source.concurrency) ~= 'table' then
    return identity
  end
  local concurrency = source.concurrency
  identity.has_concurrency = true
  identity.repository_id = impact.repository_id
  identity.group = concurrency.group
  identity.cancel_in_progress = concurrency.cancel_in_progress
  identity.valid = identity.valid and valid_exact_repository_id(identity.repository_id) and
    valid_workflow_concurrency_group(identity.group) and
    type(identity.cancel_in_progress) == 'boolean'
  return identity
end

local function admission_class_for_state(state)
  if state == 'queued' then
    return 'queued'
  end
  if state == 'dispatching' or state == 'running' or state == 'reconciling' then
    return 'active'
  end
  return 'none'
end

local function decode_pending(raw)
  if raw == false or raw == '' then
    return {}
  end
  if string.sub(raw, 1, 1) ~= '[' or string.sub(raw, -1) ~= ']' then
    return nil
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' then
    return nil
  end
  local out = {}
  local seen = {}
  for i = 1, #decoded do
    local entry = decoded[i]
    if type(entry) ~= 'table' or type(entry.id) ~= 'string' or entry.id == '' or
      type(entry.since_ms) ~= 'number' or entry.since_ms < 0 or entry.since_ms % 1 ~= 0 or
      entry.since_ms > 9007199254740991 then
      return nil
    end
    if seen[entry.id] then
      return nil
    end
    seen[entry.id] = true
    out[i] = { id = entry.id, since_ms = entry.since_ms }
  end
  return out
end

local function pending_has(state, job_id)
  for i = 1, #state.pending do
    if state.pending[i].id == job_id then
      return true
    end
  end
  return false
end

local function remove_pending(state, job_id)
  for i = 1, #state.pending do
    if state.pending[i].id == job_id then
      table.remove(state.pending, i)
      return true
    end
  end
  return false
end

local function insert_pending(state, job_id, since_ms)
  -- The list itself is the FIFO wait order. Redis linearizes each admission
  -- script, so appending preserves the exact order in which jobs started
  -- waiting even when wall-clock milliseconds tie or move backwards.
  table.insert(state.pending, { id = job_id, since_ms = since_ms })
end

local function release_concurrency_membership(state, job_id)
  remove_pending(state, job_id)
  if state.holder == job_id then
    if #state.pending > 0 then
      state.holder = state.pending[1].id
      table.remove(state.pending, 1)
    else
      state.holder = false
    end
  end
  state.touched = true
end

local function valid_sha256_or_none(key, prefix)
  if type(key) ~= 'string' then
    return false
  end
  if key == prefix .. 'none' then
    return true
  end
  if string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local digest = string.sub(key, #prefix + 1)
  return #digest == 64 and digest:match('^[0-9a-f]+$') ~= nil
end

local function valid_state_or_none(key, prefix)
  if type(key) ~= 'string' or string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local v = string.sub(key, #prefix + 1)
  return v == 'none' or v == 'queued' or v == 'dispatching' or v == 'running' or
    v == 'reconciling' or v == 'succeeded' or v == 'failed' or v == 'cancelled'
end

local function valid_repo_or_none(key, prefix)
  if type(key) ~= 'string' then
    return false
  end
  if key == prefix .. 'none' then
    return true
  end
  if string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local raw = string.sub(key, #prefix + 1)
  if not raw:match('^[1-9][0-9]*$') then
    return false
  end
  local n = tonumber(raw)
  return n ~= nil and n >= 1 and n <= 9007199254740991
end

local base = strip_suffix(KEYS[2], ':idx')
local conc_prefix = base and (base .. ':conc:') or ''
local pr_idx_prefix = base and (base .. ':idx:pr:') or ''
local dedupe_idx_prefix = base and (base .. ':idx:dedupe:') or ''
local state_idx_prefix = base and (base .. ':idx:state:') or ''
local tenant_idx_prefix = base and (base .. ':idx:tenant:') or ''
local repo_idx_prefix = base and (base .. ':idx:repo:') or ''
local pool_idx_prefix = base and (base .. ':idx:pool:') or ''
local barrier_key = KEYS[#KEYS]
local barrier_prefix = base and (base .. ':pr-cancel:') or ''
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':adm' or KEYS[4] ~= base .. ':adm_members' or KEYS[5] ~= base .. ':life:' .. id or
  (concurrency_enabled == '' and KEYS[6] ~= base .. ':conc:none') or
  (concurrency_enabled == '1' and (KEYS[6] == base .. ':conc:none' or string.sub(KEYS[6], 1, #conc_prefix) ~= conc_prefix)) or
  KEYS[7] ~= base .. ':idx:conc_queued' or
  not valid_sha256_or_none(KEYS[8], pr_idx_prefix) or
  not valid_sha256_or_none(KEYS[9], dedupe_idx_prefix) or
  not valid_state_or_none(KEYS[10], state_idx_prefix) or
  not valid_sha256_or_none(KEYS[11], tenant_idx_prefix) or
  not valid_repo_or_none(KEYS[12], repo_idx_prefix) or
  not valid_sha256_or_none(KEYS[13], pool_idx_prefix) or
  KEYS[14] ~= base .. ':idx:state:cancelled' or
  not valid_sha256_or_none(barrier_key, barrier_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end
if barrier_key ~= base .. ':pr-cancel:none' then
  local barrier_expires = tonumber(redis.call('HGET', KEYS[#KEYS], 'expires_at_ms')) or 0
  if barrier_expires > now_ms then
    return redis.error_reply('ERR_PR_ADMISSION_BARRIER')
  end
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local new_decoded = decode_payload(payload)
if not new_decoded then
  return redis.error_reply('ERR_BAD_INPUT')
end
local new_identity = concurrency_identity(new_decoded)
if new_identity.has_concurrency and not new_identity.valid then
  return redis.error_reply('ERR_BAD_INPUT')
end
local new_cancel = new_identity.cancel_in_progress

local conc_states = {}
local function make_conc_state(key, holder, raw_pending)
  if conc_states[key] ~= nil then
    return conc_states[key]
  end
  if key == base .. ':conc:none' then
    return { noop = true, holder = false, pending = {}, touched = false }
  end
  local pending = decode_pending(raw_pending)
  if pending == nil or holder == '' then
    return nil
  end
  local state = { noop = false, holder = holder, pending = pending, touched = false }
  if holder ~= false and pending_has(state, holder) then
    return nil
  end
  conc_states[key] = state
  return state
end

local new_conc_state = nil
local initial_holder = false
local initial_pending = {}
local initial_waiting = false
if concurrency_enabled == '1' then
  new_conc_state = make_conc_state(KEYS[6], redis.call('HGET', KEYS[6], 'holder'), redis.call('HGET', KEYS[6], 'pending'))
  if new_conc_state == nil then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  initial_holder = new_conc_state.holder
  initial_waiting = initial_holder ~= false or #new_conc_state.pending > 0
  for i = 1, #new_conc_state.pending do
    initial_pending[new_conc_state.pending[i].id] = true
  end
end

local mutations = {}
local mutation_by_id = {}
local seen_superseded = {}
local superseded_queued = 0
local superseded_active = 0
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
  local sup_conc_member = mutation.conc_group_member
  if sup_conc_member == nil then
    sup_conc_member = ''
  end
  if type(sup_conc_member) ~= 'string' then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen_superseded[sup_id] = true

  local ent_key = KEYS[10 + i * 5]
  local conc_key = KEYS[11 + i * 5]
  local sup_pr_key = KEYS[12 + i * 5]
  local sup_dedupe_key = KEYS[13 + i * 5]
  local sup_state_key = KEYS[14 + i * 5]
  if ent_key ~= base .. ':ent:' .. sup_id or
    (conc_key ~= base .. ':conc:none' and string.sub(conc_key, 1, #conc_prefix) ~= conc_prefix) or
    not valid_sha256_or_none(sup_pr_key, pr_idx_prefix) or
    not valid_sha256_or_none(sup_dedupe_key, dedupe_idx_prefix) or
    not valid_state_or_none(sup_state_key, state_idx_prefix) then
    return redis.error_reply('ERR_BAD_INPUT')
  end

  local current_rev = redis.call('HGET', KEYS[10 + i * 5], 'rev')
  if current_rev == false then
    return redis.error_reply('ERR_NOT_FOUND')
  end
  if tonumber(current_rev) ~= sup_if_match then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
  local old_payload = redis.call('HGET', KEYS[10 + i * 5], 'payload')
  local old_decoded = decode_payload(old_payload)
  local new_mutation_decoded = decode_payload(sup_payload)
  if not old_decoded or not new_mutation_decoded or
    old_decoded.id ~= sup_id or old_decoded.tenant_id ~= tenant or
    (old_decoded.state ~= 'queued' and old_decoded.state ~= 'dispatching' and old_decoded.state ~= 'running' and old_decoded.state ~= 'reconciling') or
    new_mutation_decoded.id ~= sup_id or new_mutation_decoded.tenant_id ~= tenant or new_mutation_decoded.state ~= 'cancelled' or
    new_mutation_decoded.revision ~= sup_if_match + 1 then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end
  local old_identity = concurrency_identity(old_decoded)
  local mutation_identity = concurrency_identity(new_mutation_decoded)
  if not old_identity.valid or not mutation_identity.valid then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  if old_identity.has_concurrency ~= mutation_identity.has_concurrency or
    old_identity.repository_key ~= mutation_identity.repository_key or
    old_identity.repository_id ~= mutation_identity.repository_id or
    old_identity.group ~= mutation_identity.group or
    old_identity.cancel_in_progress ~= mutation_identity.cancel_in_progress then
    return redis.error_reply('ERR_REVISION_MISMATCH')
  end

  local old_class = admission_class_for_state(old_decoded.state)
  if old_class == 'queued' then
    superseded_queued = superseded_queued + 1
  elseif old_class == 'active' then
    superseded_active = superseded_active + 1
  end

  if conc_key ~= base .. ':conc:none' then
    local mutation_conc_state = make_conc_state(conc_key, redis.call('HGET', KEYS[11 + i * 5], 'holder'), redis.call('HGET', KEYS[11 + i * 5], 'pending'))
    if mutation_conc_state == nil then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
    local is_holder = mutation_conc_state.holder == sup_id
    local is_pending = pending_has(mutation_conc_state, sup_id)
    if not is_holder and not is_pending then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
    if conc_key == KEYS[6] and is_holder and new_cancel ~= true then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
  end

  mutations[i] = {
    id = sup_id,
    if_match = sup_if_match,
    payload = sup_payload,
    ent_key = ent_key,
    conc_key = conc_key,
    pr_key = sup_pr_key,
    dedupe_key = sup_dedupe_key,
    state_key = sup_state_key,
    conc_member = sup_conc_member,
    old_class = old_class,
  }
  mutation_by_id[sup_id] = mutations[i]
end

if concurrency_enabled == '1' then
  for pending_id, _ in pairs(initial_pending) do
    if mutation_by_id[pending_id] == nil then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
  end
  if initial_holder ~= false and new_cancel == true and mutation_by_id[initial_holder] == nil then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
end

local tenant_key = cjson.encode(tenant)
local member_key = tenant_key .. ':' .. id
local queued = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':queued')) or 0
local active = tonumber(redis.call('HGET', KEYS[3], tenant_key .. ':active')) or 0
local effective_queued = queued - superseded_queued
if effective_queued < 0 then
  effective_queued = 0
end
local effective_active = active - superseded_active
if effective_active < 0 then
  effective_active = 0
end
if max_active > 0 and effective_active >= max_active then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end
if class == 'queued' and max_queued > 0 and effective_queued + 1 > max_queued then
  return redis.error_reply('ERR_QUOTA_EXCEEDED')
end

for i = 1, superseded_count do
  local mutation = mutations[i]
  redis.call('HSET', KEYS[10 + i * 5],
    'rev', mutation.if_match + 1,
    'payload', mutation.payload,
    'updated_ms', now_ms)
  if mutation.old_class ~= 'none' then
    local count_field = tenant_key .. ':' .. mutation.old_class
    local count = tonumber(redis.call('HGET', KEYS[3], count_field)) or 0
    if count > 0 then
      redis.call('HSET', KEYS[3], count_field, string.format('%.0f', count - 1))
    end
  end
  redis.call('HDEL', KEYS[4], tenant_key .. ':' .. mutation.id)
  if mutation.pr_key ~= base .. ':idx:pr:none' then
    redis.call('ZREM', KEYS[12 + i * 5], mutation.id)
  end
  if mutation.dedupe_key ~= base .. ':idx:dedupe:none' then
    redis.call('ZREM', KEYS[13 + i * 5], mutation.id)
  end
  if mutation.state_key ~= base .. ':idx:state:none' and mutation.state_key ~= KEYS[14] then
    redis.call('ZREM', KEYS[14 + i * 5], mutation.id)
  end
  redis.call('ZADD', KEYS[14], 0, mutation.id)
  if mutation.conc_key ~= base .. ':conc:none' then
    local state = conc_states[mutation.conc_key]
    release_concurrency_membership(state, mutation.id)
    if mutation.conc_key ~= KEYS[6] then
      if state.holder == false then
        redis.call('HDEL', KEYS[11 + i * 5], 'holder')
      else
        redis.call('HSET', KEYS[11 + i * 5], 'holder', state.holder)
      end
      if #state.pending == 0 then
        redis.call('HDEL', KEYS[11 + i * 5], 'pending')
      else
        redis.call('HSET', KEYS[11 + i * 5], 'pending', cjson.encode(state.pending))
      end
      if mutation.conc_member ~= '' then
        if state.holder == false and #state.pending == 0 then
          redis.call('ZREM', KEYS[7], mutation.conc_member)
        else
          redis.call('ZADD', KEYS[7], 0, mutation.conc_member)
        end
      end
    end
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
if KEYS[8] ~= base .. ':idx:pr:none' then
  redis.call('ZADD', KEYS[8], 0, id)
end
if class == 'queued' and KEYS[9] ~= base .. ':idx:dedupe:none' then
  redis.call('ZADD', KEYS[9], 0, id)
end
if KEYS[10] ~= base .. ':idx:state:none' then
  redis.call('ZADD', KEYS[10], 0, id)
end
if KEYS[11] ~= base .. ':idx:tenant:none' then
  redis.call('ZADD', KEYS[11], 0, id)
end
if KEYS[12] ~= base .. ':idx:repo:none' then
  redis.call('ZADD', KEYS[12], 0, id)
end
if KEYS[13] ~= base .. ':idx:pool:none' then
  redis.call('ZADD', KEYS[13], 0, id)
end
if concurrency_enabled == '1' then
  -- Occupancy is decided from the state as it existed when this admission was
  -- linearized. A job that had any active or waiting occupant starts as
  -- pending even when this same transition also cancels those occupants; the
  -- reconciliation worker then promotes it atomically instead of letting it
  -- jump the queue. This also covers the transient no-holder/pending state of
  -- a cancel-in-progress replacement that reconciliation has not promoted yet.
  if initial_waiting then
    insert_pending(new_conc_state, id, now_ms)
  else
    new_conc_state.holder = id
  end
  new_conc_state.touched = true
  if new_conc_state.holder == false then
    redis.call('HDEL', KEYS[6], 'holder')
  else
    redis.call('HSET', KEYS[6], 'holder', new_conc_state.holder)
  end
  if #new_conc_state.pending == 0 then
    redis.call('HDEL', KEYS[6], 'pending')
  else
    redis.call('HSET', KEYS[6], 'pending', cjson.encode(new_conc_state.pending))
  end
  if class == 'queued' or #new_conc_state.pending > 0 then
    redis.call('ZADD', KEYS[7], 0, conc_group_member)
  end
end
return 1
