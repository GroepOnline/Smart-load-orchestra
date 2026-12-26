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
