-- control_entity_remove.lua — revision-checked delete for a control-plane entity.
--
-- Single slot: KEYS[1], KEYS[2], and KEYS[3] share the same {tenant:ctl-...} hash tag.
-- KEYS[1] = {tenant:ctl-<kind>}:ent:<id>
-- KEYS[2] = {tenant:ctl-<kind>}:idx
-- KEYS[3] = {tenant:ctl-<kind>}:meta
-- ARGV[1] = id
-- ARGV[2] = if_match (integer >= 1)
-- Returns 1 or redis.error_reply.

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

local base = strip_suffix(KEYS[2], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ent:' .. id or KEYS[3] ~= base .. ':meta' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HGET', KEYS[1], 'rev')
if cur == false then
  return redis.error_reply('ERR_NOT_FOUND')
end
if tonumber(cur) ~= if_match then
  return redis.error_reply('ERR_REVISION_MISMATCH')
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], id)
redis.call('HINCRBY', KEYS[3], 'kind_rev', 1)
return 1
