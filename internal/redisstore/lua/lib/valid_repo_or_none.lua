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
