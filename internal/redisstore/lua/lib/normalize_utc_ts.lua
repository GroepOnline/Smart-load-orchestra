local function normalize_utc_ts(ts)
  if type(ts) ~= 'string' then
    return nil
  end
  local base, frac = ts:match('^(%d%d%d%d%-%d%d%-%d%dT%d%d:%d%d:%d%d)%.?(%d*)Z$')
  if not base then
    return nil
  end
  if #frac > 9 then
    frac = frac:sub(1, 9)
  elseif #frac < 9 then
    frac = frac .. string.rep('0', 9 - #frac)
  end
  return base .. '.' .. frac .. 'Z'
end
