-- control_approval_index_backfill_entry.lua — atomically recheck an Approval
-- entity's live state before backfilling its same-slot secondary indexes.
--
-- Single slot: every key shares the {tenant:ctl-approval} hash tag.
-- KEYS[1] = {tenant:ctl-approval}:ent:<id>
-- KEYS[2] = {tenant:ctl-approval}:idx:active:<sha256> (or :idx:active:none)
-- KEYS[3] = {tenant:ctl-approval}:idx:consumed
-- ARGV[1] = approval_id
-- ARGV[2] = expected action
-- ARGV[3] = expected resource_id
-- ARGV[4] = expected status
-- ARGV[5] = expected consumed token ('' when unconsumed)
-- Returns a 3-element array [active_indexed, consumed_indexed, retry] (0 or 1 each) or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 5 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local approval_id = ARGV[1]
local expected_action = ARGV[2]
local expected_resource_id = ARGV[3]
local expected_status = ARGV[4]
local expected_token = ARGV[5]
if type(approval_id) ~= 'string' or approval_id == '' or
  type(expected_action) ~= 'string' or expected_action == '' or
  type(expected_resource_id) ~= 'string' or expected_resource_id == '' or
  type(expected_status) ~= 'string' or expected_status == '' or
  type(expected_token) ~= 'string' then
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

local base = strip_suffix(KEYS[3], ':idx:consumed')
local active_prefix = (base or '') .. ':idx:active:'
if not base or not base:match('^%{[^{}]+%}$') or
  KEYS[1] ~= base .. ':ent:' .. approval_id or
  not valid_sha256_or_none(KEYS[2], active_prefix) then
  return redis.error_reply('ERR_BAD_INPUT')
end

local raw = redis.call('HGET', KEYS[1], 'payload')
if raw == false or raw == '' then
  return { 0, 0, 0 }
end

local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' or decoded.id ~= approval_id then
  return redis.error_reply('ERR_BAD_INPUT')
end

local action = decoded.action or ''
local resource_id = decoded.resource_id or ''
local status = decoded.status or ''
local token = ''
if type(decoded.consumption) == 'table' and type(decoded.consumption.token) == 'string' then
  token = decoded.consumption.token
end

if action ~= expected_action or resource_id ~= expected_resource_id or
  status ~= expected_status or token ~= expected_token then
  return { 0, 0, 1 }
end

local active_indexed = 0
local consumed_indexed = 0

if token == '' and (status == 'pending' or status == 'approved') then
  if KEYS[2] ~= active_prefix .. 'none' then
    redis.call('ZADD', KEYS[2], 0, approval_id)
    active_indexed = 1
  end
elseif token ~= '' and status == 'approved' then
  redis.call('HSET', KEYS[3], token, approval_id)
  consumed_indexed = 1
end

return { active_indexed, consumed_indexed, 0 }
