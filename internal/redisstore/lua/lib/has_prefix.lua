local function has_prefix(key, prefix)
  return type(key) == 'string' and #key > #prefix and string.sub(key, 1, #prefix) == prefix
end
