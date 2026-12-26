-- control_job_concurrency_release_holder.lua — atomically clear a stale
-- (missing or terminal) workflow-concurrency holder when it still matches
-- expected_holder_id or when the holder field is already absent, promoting
-- the oldest pending job or pruning the idle group.
--
-- Single slot: every key shares the {tenant:ctl-job} hash tag.
-- KEYS[1] = {tenant:ctl-job}:idx
-- KEYS[2] = {tenant:ctl-job}:conc:<sha256>
-- KEYS[3] = {tenant:ctl-job}:idx:conc_queued
-- ARGV[1] = concurrency group member (<repository_id>:<lower(group)>)
-- ARGV[2] = expected stale holder job id
-- Returns the promoted job id, an empty string when cleared/unchanged with no
-- promotion, or redis.error_reply.

if #KEYS ~= 3 or #ARGV ~= 2 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local conc_group_member = ARGV[1]
local expected_holder = ARGV[2]
if type(conc_group_member) ~= 'string' or conc_group_member == '' or
  type(expected_holder) ~= 'string' or expected_holder == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[1], ':idx')
if not base or not base:match('^%{[^{}]+%}$') or KEYS[2] == base .. ':conc:none' or
  string.sub(KEYS[2], 1, #(base .. ':conc:')) ~= base .. ':conc:' or
  KEYS[3] ~= base .. ':idx:conc_queued' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local holder = redis.call('HGET', KEYS[2], 'holder')
if holder == '' then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end
local pending = decode_pending(redis.call('HGET', KEYS[2], 'pending'))
if pending == nil then
  return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
end
if holder ~= false then
  for i = 1, #pending do
    if pending[i].id == holder then
      return redis.error_reply('ERR_CONCURRENCY_CONFLICT')
    end
  end
end
if holder ~= false and holder ~= expected_holder then
  return ''
end
if #pending == 0 then
  redis.call('HDEL', KEYS[2], 'holder')
  redis.call('ZREM', KEYS[3], conc_group_member)
  return ''
end
local promoted = pending[1].id
table.remove(pending, 1)
redis.call('HSET', KEYS[2], 'holder', promoted)
if #pending == 0 then
  redis.call('HDEL', KEYS[2], 'pending')
else
  redis.call('HSET', KEYS[2], 'pending', cjson.encode(pending))
end
-- The promoted holder is still queued until dispatch succeeds.
redis.call('ZADD', KEYS[3], 0, conc_group_member)
return promoted
