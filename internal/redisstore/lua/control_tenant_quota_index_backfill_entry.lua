-- control_tenant_quota_index_backfill_entry.lua — atomically recheck a
-- TenantQuota entity's live tenant_id before backfilling its same-slot tenant
-- secondary index.
--
-- Single slot: KEYS[1] and KEYS[2] share the {tenant:ctl-tenant-quota} hash tag.
-- KEYS[1] = {tenant:ctl-tenant-quota}:ent:<id>
-- KEYS[2] = {tenant:ctl-tenant-quota}:idx:tenant:<sha256>
-- ARGV[1] = id
-- ARGV[2] = expected_tenant_id
-- Returns:
--   0 = entity concurrently deleted (not indexed, do not retry)
--   1 = indexed into KEYS[2]
--   2 = entity tenant_id changed concurrently (caller should reload and retry)
--   3 = entity payload malformed or missing id/tenant_id (skipped, do not retry)

if #KEYS ~= 2 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local expected_tenant = ARGV[2]
if type(id) ~= 'string' or id == '' or type(expected_tenant) ~= 'string' or expected_tenant == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local base = strip_suffix(KEYS[1], ':ent:' .. id)
local idx_prefix = base and (base .. ':idx:tenant:') or ''
local digest = (base and string.sub(KEYS[2], 1, #idx_prefix) == idx_prefix) and string.sub(KEYS[2], #idx_prefix + 1) or ''
if not base or not base:match('^%{[^{}]+%}$') or #digest ~= 64 or not digest:match('^[0-9a-f]+$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return 0
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= id or
  type(decoded.tenant_id) ~= 'string' or decoded.tenant_id == '' then
  return 3
end

if decoded.tenant_id ~= expected_tenant then
  return 2
end

redis.call('ZADD', KEYS[2], 0, id)
return 1
