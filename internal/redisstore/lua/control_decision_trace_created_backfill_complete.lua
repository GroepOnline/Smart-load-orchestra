-- control_decision_trace_created_backfill_complete.lua — atomically publish the
-- durable decision-trace creation-time index backfill completion marker after
-- startup backfill finishes.
--
-- Single slot: key uses the {tenant:ctl-decision-trace} hash tag.
-- KEYS[1] = {tenant:ctl-decision-trace}:idx-created-backfill-complete
-- No ARGV. Returns 1.

if #KEYS ~= 1 or #ARGV ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local suffix = ':idx-created-backfill-complete'
local key = KEYS[1]
if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = string.sub(key, 1, #key - #suffix)
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end

redis.call('SET', KEYS[1], '1')
return 1
