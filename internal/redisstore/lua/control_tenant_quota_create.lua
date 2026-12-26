-- control_tenant_quota_create.lua — atomically create a TenantQuota entity,
-- advance its persistent incarnation counter, and add it to both the primary
-- entity index and its same-slot tenant secondary index.
--
-- Single slot: KEYS[1..4] share the {tenant:ctl-tenant-quota} hash tag.
-- KEYS[1] = {tenant:ctl-tenant-quota}:ent:<id>
-- KEYS[2] = {tenant:ctl-tenant-quota}:idx
-- KEYS[3] = {tenant:ctl-tenant-quota}:life:<id>
-- KEYS[4] = {tenant:ctl-tenant-quota}:idx:tenant:<sha256>
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- Returns 1 (initial revision) or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if #KEYS ~= 4 or not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local payload = ARGV[3]
if not id or id == '' or not payload or payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

local function valid_tenant_idx(key, prefix)
  if type(key) ~= 'string' or string.sub(key, 1, #prefix) ~= prefix then
    return false
  end
  local digest = string.sub(key, #prefix + 1)
  return #digest == 64 and digest:match('^[0-9a-f]+$') ~= nil
end

local base = strip_suffix(KEYS[2], ':idx')
local tenant_idx_prefix = base and (base .. ':idx:tenant:') or ''
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':life:' .. id or
  not valid_tenant_idx(KEYS[4], tenant_idx_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end

local generation = redis.call('HINCRBY', KEYS[3], 'value', 1)
redis.call('HSET', KEYS[1],
  'id', id,
  'rev', 1,
  'generation', generation,
  'payload', payload,
  'created_ms', now_ms,
  'updated_ms', now_ms)
redis.call('ZADD', KEYS[2], 0, id)
redis.call('ZADD', KEYS[4], 0, id)
return 1
