-- control_approval_create_lifecycle.lua — atomically create an Approval entity,
-- advance its persistent incarnation counter, and update its same-slot secondary indexes.
--
-- Single slot: every key shares the {tenant:ctl-approval} hash tag.
-- KEYS[1] = {tenant:ctl-approval}:ent:<id>
-- KEYS[2] = {tenant:ctl-approval}:idx
-- KEYS[3] = {tenant:ctl-approval}:life:<id>
-- KEYS[4] = {tenant:ctl-approval}:idx:active:<sha256> (or :idx:active:none)
-- KEYS[5] = {tenant:ctl-approval}:idx:consumed
-- ARGV[1] = now_ms
-- ARGV[2] = id
-- ARGV[3] = payload
-- ARGV[4] = is_active ('0' or '1')
-- ARGV[5] = consumed_token ('' when unconsumed)
-- Returns 1 (initial revision) or redis.error_reply.

if #KEYS ~= 5 or #ARGV ~= 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local id = ARGV[2]
local payload = ARGV[3]
local is_active = ARGV[4]
local consumed_token = ARGV[5]
if not id or id == '' or not payload or payload == '' or
  (is_active ~= '0' and is_active ~= '1') or type(consumed_token) ~= 'string' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end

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

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  KEYS[3] ~= base .. ':life:' .. id or
  not valid_sha256_or_none(KEYS[4], base .. ':idx:active:') or
  KEYS[5] ~= base .. ':idx:consumed' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('ERR_ALREADY_EXISTS')
end
if consumed_token ~= '' then
  local owner = redis.call('HGET', KEYS[5], consumed_token)
  if owner and owner ~= id then
    return redis.error_reply('ERR_ALREADY_EXISTS')
  end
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

if is_active == '1' and KEYS[4] ~= base .. ':idx:active:none' then
  redis.call('ZADD', KEYS[4], 0, id)
end
if consumed_token ~= '' then
  redis.call('HSET', KEYS[5], consumed_token, id)
end

return 1
