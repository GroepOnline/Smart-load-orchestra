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
