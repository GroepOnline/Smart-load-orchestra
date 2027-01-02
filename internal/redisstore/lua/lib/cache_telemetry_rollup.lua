-- cache_telemetry_rollup.lua — shared helpers for atomic Attempt cache_telemetry
-- rollup maintenance in the {tenant:ctl-attempt} hash slot.

local function clamp_nonneg_int(v)
  if type(v) ~= 'number' or v ~= v or v <= 0 then
    return 0
  end
  return math.floor(v)
end

local function extract_cache_telemetry(raw)
  if not raw or raw == false or raw == '' then
    return 0, 0, 0, 0, 0, 0, 0
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= 'table' then
    return 0, 0, 0, 0, 0, 0, 0
  end
  local ct = decoded.cache_telemetry
  if type(ct) ~= 'table' then
    return 0, 0, 0, 0, 0, 0, 0
  end
  return 1,
    clamp_nonneg_int(ct.hits),
    clamp_nonneg_int(ct.misses),
    clamp_nonneg_int(ct.remote_hits),
    clamp_nonneg_int(ct.remote_misses),
    clamp_nonneg_int(ct.remote_download_bytes),
    clamp_nonneg_int(ct.remote_upload_bytes)
end

local function apply_cache_telemetry_delta(key_idx, old_raw, new_raw)
  local os, oh, om, orh, orm, ord, oru = extract_cache_telemetry(old_raw)
  local ns, nh, nm, nrh, nrm, nrd, nru = extract_cache_telemetry(new_raw)
  local ds = ns - os
  local dh = nh - oh
  local dm = nm - om
  local drh = nrh - orh
  local drm = nrm - orm
  local drd = nrd - ord
  local dru = nru - oru
  if ds ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'sample_attempts', ds) end
  if dh ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'hits', dh) end
  if dm ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'misses', dm) end
  if drh ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'remote_hits', drh) end
  if drm ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'remote_misses', drm) end
  if drd ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'remote_download_bytes', drd) end
  if dru ~= 0 then redis.call('HINCRBY', KEYS[key_idx], 'remote_upload_bytes', dru) end
end
