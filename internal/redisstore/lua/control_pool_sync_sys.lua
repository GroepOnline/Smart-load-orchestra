-- control_pool_sync_sys.lua — project System status into {pool:<pid>}:sys:<sid>.
--
-- Single slot: KEYS[1] = {pool:<pid>}:sys:<sid>
-- ARGV[1] = status
-- Returns 1 or redis.error_reply.

local status = ARGV[1]
if not status or status == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
redis.call('HSET', KEYS[1], 'status', status)
return 1
