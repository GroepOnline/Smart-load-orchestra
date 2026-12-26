local function extract_consumed_token(raw)
  if raw == false or raw == '' then
    return ''
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' or type(decoded.consumption) ~= 'table' then
    return ''
  end
  if type(decoded.consumption.token) == 'string' then
    return decoded.consumption.token
  end
  return ''
end
