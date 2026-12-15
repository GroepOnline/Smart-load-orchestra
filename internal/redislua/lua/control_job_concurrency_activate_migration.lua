-- control_job_concurrency_activate_migration.lua — atomically publish the
-- durable migration completion marker and the exact repository-ID activation
-- marker after the full migration scan has succeeded. The separate completion
-- marker lets an operator remove activation as a rollback without a restart
-- silently reactivating the cutover.
--
-- Single slot: both keys share the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:conc-id-migration-complete
-- KEYS[2] = {tenant:ctl-job}:conc-id-activated
-- No ARGV. Returns 1.

if #KEYS ~= 2 or #ARGV ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local function marker_parts(key, suffix)
  if type(key) ~= 'string' or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.match(key, '^(%{[^{}]+%})')
end

local complete_base = marker_parts(KEYS[1], ':conc-id-migration-complete')
local activated_base = marker_parts(KEYS[2], ':conc-id-activated')
if not complete_base or not activated_base or complete_base ~= activated_base then
  return redis.error_reply('ERR_BAD_INPUT')
end

redis.call('SET', KEYS[1], '1')
redis.call('SET', KEYS[2], '1')
return 1
