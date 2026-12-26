-- control_approval_remove.lua — revision-checked delete for an Approval entity
-- with atomic same-slot secondary index cleanup.
--
-- Single slot: every key shares the {tenant:ctl-approval} hash tag.
-- KEYS[1] = {tenant:ctl-approval}:ent:<id>
-- KEYS[2] = {tenant:ctl-approval}:idx
-- KEYS[3] = {tenant:ctl-approval}:idx:active:<sha256> (or :idx:active:none)
-- KEYS[4] = {tenant:ctl-approval}:idx:consumed
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- Returns 1 or redis.error_reply.

if #KEYS ~= 4 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local id = ARGV[1]
local if_match = tonumber(ARGV[2])
if not id or id == '' or not if_match or if_match < 1 or if_match % 1 ~= 0 or if_match > 9007199254740991 then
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

local base = strip_suffix(KEYS[2], ':idx')
local active_prefix = (base or '') .. ':idx:active:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. id or
  not valid_sha256_or_none(KEYS[3], active_prefix) or
  KEYS[4] ~= base .. ':idx:consumed' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

local old_payload = redis.call('HGET', KEYS[1], 'payload')
local old_token = extract_consumed_token(old_payload)

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
if KEYS[3] ~= active_prefix .. 'none' then
  redis.call('ZREM', KEYS[3], id)
end
if old_token ~= '' then
  if redis.call('HGET', KEYS[4], old_token) == id then
    redis.call('HDEL', KEYS[4], old_token)
  end
end

return 1
