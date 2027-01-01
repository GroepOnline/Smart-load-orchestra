local function valid_state_or_none(key, prefix)
  if type(key) ~= 'string' or string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local v = string.sub(key, #prefix + 1)
  return v == 'none' or v == 'queued' or v == 'awaiting_approval' or v == 'dispatching' or v == 'running' or
    v == 'reconciling' or v == 'retry_wait' or v == 'succeeded' or v == 'failed' or v == 'cancelled'
end
