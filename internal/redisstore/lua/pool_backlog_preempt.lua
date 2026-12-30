-- pool_backlog_preempt.lua — atomically claim an in-flight preemption marker
-- for an active attempt inside {pool:<pid>}:backlog:preempt using HSETNX.
--
-- KEYS[1] = {pool:<pid>}:backlog:preempt
-- ARGV[1] = field ('att:<attempt_id>')
-- ARGV[2] = json payload
-- Returns 1 if newly claimed, 0 if already claimed.

if #KEYS ~= 1 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local field = ARGV[1]
local payload = ARGV[2]
if field == '' or payload == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':backlog:preempt')
if not base or not base:match('^%{[^{}]+%}$') then
  return redis.error_reply('ERR_BAD_INPUT')
end
return redis.call('HSETNX', KEYS[1], field, payload)
