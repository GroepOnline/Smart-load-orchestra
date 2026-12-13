-- control_job_concurrency_migrate_legacy.lua — atomically merge legacy
-- repository-name-keyed workflow-concurrency occupancy into the exact
-- repository-ID key for one exact identity.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag. The caller
-- groups only keys already mapped from immutable job admission payloads; this
-- script validates shape and consistency but cannot prove repository identity.
-- KEYS[1] = exact {tenant:ctl-job}:conc:<sha256>
-- KEYS[2..] = legacy {tenant:ctl-job}:conc:<sha256>
-- ARGV[1] = exact repository id, ARGV[2] = lowercase group,
-- ARGV[3] = JSON array of lowercase repository names aligned to the legacy
-- KEYS, ARGV[4] = exact count of occupant entity KEYS appended after them.
-- Returns cjson fields migrated, legacy_keys, holder, pending, or redis.error_reply.

if #KEYS < 2 or #ARGV ~= 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function valid_printable(value)
  if type(value) ~= 'string' or value == '' or #value > 256 then
    return false
  end
  if string.byte(value, 1) == 32 or string.byte(value, #value) == 32 then
    return false
  end
  for i = 1, #value do
    local byte = string.byte(value, i)
    if byte < 32 or byte > 126 then
      return false
    end
  end
  return true
end

local expected_repository_id = tonumber(ARGV[1])
local expected_group = ARGV[2]
if not expected_repository_id or expected_repository_id < 1 or
  expected_repository_id > 9007199254740991 or expected_repository_id % 1 ~= 0 or
  not valid_printable(expected_group) or expected_group ~= string.lower(expected_group) then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ok_repos, legacy_repos = pcall(cjson.decode, ARGV[3])
local expected_entity_count = tonumber(ARGV[4])
if not ok_repos or type(legacy_repos) ~= 'table' or
  not expected_entity_count or expected_entity_count < 0 or expected_entity_count % 1 ~= 0 or
  #KEYS ~= 1 + #legacy_repos + expected_entity_count then
  return redis.error_reply('ERR_BAD_INPUT')
end
for i = 1, #legacy_repos do
  if not valid_printable(legacy_repos[i]) or legacy_repos[i] ~= string.lower(legacy_repos[i]) then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local function key_parts(key)
  if type(key) ~= 'string' then
    return nil
  end
  local base, digest = string.match(key, '^(%{[^{}]+%}):conc:([0-9a-f]+)$')
  if not base or #digest ~= 64 then
    return nil
  end
  return base, digest
end

local exact_base = key_parts(KEYS[1])
if not exact_base then
  return redis.error_reply('ERR_BAD_INPUT')
end
local seen_keys = {}
seen_keys[KEYS[1]] = true
for i = 2, 1 + #legacy_repos do
  local legacy_base = key_parts(KEYS[i])
  if not legacy_base or legacy_base ~= exact_base or seen_keys[KEYS[i]] then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen_keys[KEYS[i]] = true
end

local entity_payloads = {}
local seen_entity_keys = {}
for key_index = 2 + #legacy_repos, #KEYS do
  local entity_base, entity_id = string.match(KEYS[key_index], '^(%{[^{}]+%}):ent:(.+)$')
  if not entity_base or entity_base ~= exact_base or entity_id == '' or seen_entity_keys[KEYS[key_index]] then
    return redis.error_reply('ERR_BAD_INPUT')
  end
  seen_entity_keys[KEYS[key_index]] = true
  local raw = redis.call('HGET', KEYS[key_index], 'payload')
  if raw == false then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' or decoded.id ~= entity_id then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  entity_payloads[entity_id] = decoded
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
    for field, _ in pairs(entry) do
      if field ~= 'id' and field ~= 'since_ms' then
        return nil
      end
    end
    if seen[entry.id] then
      return nil
    end
    seen[entry.id] = true
    out[i] = { id = entry.id, since_ms = entry.since_ms }
  end
  return out
end

local function read_state(key_index)
  if redis.call('EXISTS', KEYS[key_index]) == 0 then
    return { exists = false, holder = false, pending = {}, empty = true }
  end
  local fields = redis.call('HKEYS', KEYS[key_index])
  for i = 1, #fields do
    if fields[i] ~= 'holder' and fields[i] ~= 'pending' then
      return nil
    end
  end
  local holder = redis.call('HGET', KEYS[key_index], 'holder')
  if holder == '' then
    return nil
  end
  local pending = decode_pending(redis.call('HGET', KEYS[key_index], 'pending'))
  if pending == nil then
    return nil
  end
  for i = 1, #pending do
    if holder == pending[i].id then
      return nil
    end
  end
  local empty = holder == false and #pending == 0
  return { exists = true, holder = holder, pending = pending, empty = empty }
end

local exact = read_state(1)
if exact == nil or (exact.exists and exact.empty) then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end
local exact_occupied = exact.holder ~= false or #exact.pending > 0

local active_job_state = {
  queued = true,
  dispatching = true,
  running = true,
  reconciling = true,
}
local function valid_occupant(id, expected_repo)
  if type(id) ~= 'string' or id == '' then
    return false
  end
  local decoded = entity_payloads[id]
  if type(decoded) ~= 'table' or not active_job_state[decoded.state] then
    return false
  end
  if type(decoded.impact) ~= 'table' or decoded.impact.repository_id ~= expected_repository_id then
    return false
  end
  if expected_repo ~= nil and (type(decoded.impact.repo) ~= 'string' or string.lower(decoded.impact.repo) ~= expected_repo) then
    return false
  end
  local source = decoded.impact.source_event
  if type(source) ~= 'table' or type(source.concurrency) ~= 'table' then
    return false
  end
  local concurrency = source.concurrency
  return type(concurrency.group) == 'string' and string.lower(concurrency.group) == expected_group and
    type(concurrency.cancel_in_progress) == 'boolean'
end

local function valid_state_occupants(state, expected_repo)
  if state.holder ~= false and not valid_occupant(state.holder, expected_repo) then
    return false
  end
  for i = 1, #state.pending do
    if not valid_occupant(state.pending[i].id, expected_repo) then
      return false
    end
  end
  return true
end

if not valid_state_occupants(exact, nil) then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end

local legacy_states = {}
local legacy_occupied = false
for i = 2, 1 + #legacy_repos do
  local state = read_state(i)
  if state == nil or not valid_state_occupants(state, legacy_repos[i - 1]) then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  legacy_states[i - 1] = state
  if state.exists and (state.holder ~= false or #state.pending > 0) then
    legacy_occupied = true
  end
end

if exact_occupied and legacy_occupied then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end

local merged_holder = false
local merged_pending = {}
local order = 0
if exact_occupied then
  merged_holder = exact.holder
  for i = 1, #exact.pending do
    order = order + 1
    table.insert(merged_pending, {
      id = exact.pending[i].id,
      since_ms = exact.pending[i].since_ms,
      migration_order = order,
    })
  end
end

for i = 1, #legacy_states do
  local state = legacy_states[i]
  if state.exists and state.empty then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  if state.holder ~= false then
    if merged_holder ~= false then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
    merged_holder = state.holder
  end
  for j = 1, #state.pending do
    order = order + 1
    table.insert(merged_pending, {
      id = state.pending[j].id,
      since_ms = state.pending[j].since_ms,
      migration_order = order,
    })
  end
end

table.sort(merged_pending, function(left, right)
  if left.since_ms == right.since_ms then
    return (left.migration_order or 0) < (right.migration_order or 0)
  end
  return left.since_ms < right.since_ms
end)

local seen_pending = {}
for i = 1, #merged_pending do
  local entry = merged_pending[i]
  if seen_pending[entry.id] or entry.id == merged_holder then
    return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
  end
  seen_pending[entry.id] = true
  entry.migration_order = nil
end

local deleted = 0
for i = 2, 1 + #legacy_repos do
  deleted = deleted + redis.call('DEL', KEYS[i])
end

if merged_holder ~= false then
  redis.call('HSET', KEYS[1], 'holder', merged_holder)
end
if #merged_pending > 0 then
  redis.call('HSET', KEYS[1], 'pending', cjson.encode(merged_pending))
end

local holder_out = ''
if merged_holder ~= false then
  holder_out = merged_holder
end
return cjson.encode({
  migrated = legacy_occupied and 1 or 0,
  legacy_keys = deleted,
  holder = holder_out,
  pending = #merged_pending,
})
