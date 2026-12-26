local function decode_pending(raw, strict)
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
    if strict then
      for field, _ in pairs(entry) do
        if field ~= 'id' and field ~= 'since_ms' then
          return nil
        end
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
