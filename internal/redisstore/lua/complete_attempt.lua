-- complete_attempt.lua — settle a held lease into a terminal state.
--
-- No System.status check: completing is reporting a fact and must stay
-- possible after the system left 'online'.
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:ctr        hash: seq, inflight
-- KEYS[2] = {pool:<pid>}:att:<aid>  hash: state, sys, fence, lease_exp, ...
-- KEYS[3] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
-- KEYS[4] = {pool:<pid>}:sys:<sid>  hash: err_streak
-- KEYS[5] = {pool:<pid>}:budget_actions zset: attempt_id -> due_ms for budget accounting
-- KEYS[6] = {pool:<pid>}:cancel_actions zset: attempt_id -> cancellation propagation due_ms
-- KEYS[7] = {pool:<pid>}:sys:<sid>:leases zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms
-- ARGV[2] = fence          fence token presented by the lease holder
-- ARGV[3] = sys_id         expected holder system
-- ARGV[4] = attempt_id     attempt completed (zset member)
-- ARGV[5] = outcome        'succeeded' | 'failed' | 'cancelled'
-- ARGV[6] = reason         free-form outcome detail (may be '')
-- ARGV[7] = measured_usage integer units consumed by the attempt (>= 0)
-- ARGV[8] = outcome_class  semantic terminal classification
-- ARGV[9] = legacy_budget_id optional resolved Job budget ('' means none)
-- ARGV[10] = executor_digest optional exact sha256:<64 lowercase hex> evidence ('' means legacy/unknown)
-- ARGV[11] = measured_duration_ms optional exact integer milliseconds ('' means absent/legacy)
-- ARGV[12] = log_complete optional exact boolean ('true'/'false'; '' means absent/legacy;
-- terminal replay with '' is a non-mutating compatibility no-op)
-- ARGV[13] = outputs_json optional canonical JSON object string ('' means none)
-- ARGV[14] = cache_telemetry optional JSON-encoded AttemptCacheTelemetry ('' means absent;
-- terminal replay with '' is a non-mutating compatibility no-op)
-- ARGV[15] = summary optional bounded redacted Markdown step summary ('' means none)
-- ARGV[16] = annotations_json optional JSON-encoded []AttemptAnnotation ('' means none)
-- Returns the outcome string or redis.error_reply.

if #KEYS ~= 7 or #ARGV < 12 or #ARGV > 16 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local sys_id = ARGV[3]
local aid = ARGV[4]
local outcome = ARGV[5]
local reason = ARGV[6]
local measured_usage = tonumber(ARGV[7])
local outcome_class = ARGV[8]
local legacy_budget_id = ARGV[9]
local executor_digest = ARGV[10]
local measured_duration_ms = ARGV[11]
local log_complete = ARGV[12]
local outputs_json = ARGV[13] or ''
local cache_telemetry = ARGV[14] or ''
local summary = ARGV[15] or ''
local annotations_json = ARGV[16] or ''
if executor_digest ~= '' then
  if #executor_digest ~= 71 or executor_digest:sub(1, 7) ~= 'sha256:' or executor_digest:sub(8):match('[^0-9a-f]') then
    return redis.error_reply('ERR_BAD_EXECUTOR_DIGEST')
  end
end
if measured_usage == nil or measured_usage < 0 or measured_usage > 9007199254740991 or measured_usage % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_MEASURED_USAGE')
end
local measured_raw = string.format('%.0f', measured_usage)
local measured_duration_raw = ''
if measured_duration_ms ~= '' then
  local measured_duration = tonumber(measured_duration_ms)
  if measured_duration == nil or measured_duration < 0 or measured_duration > 9007199254740991 or measured_duration % 1 ~= 0 then
    return redis.error_reply('ERR_BAD_MEASURED_DURATION')
  end
  measured_duration_raw = string.format('%.0f', measured_duration)
end
if log_complete ~= '' and log_complete ~= 'true' and log_complete ~= 'false' then
  return redis.error_reply('ERR_BAD_LOG_COMPLETE')
end
if cache_telemetry ~= '' then
  if #cache_telemetry > 4096 or cache_telemetry:match('^%s*{') == nil then
    return redis.error_reply('ERR_BAD_CACHE_TELEMETRY')
  end
  local ok_ct, parsed_ct = pcall(cjson.decode, cache_telemetry)
  if not ok_ct or type(parsed_ct) ~= 'table' then
    return redis.error_reply('ERR_BAD_CACHE_TELEMETRY')
  end
end

local base = strip_suffix(KEYS[1], ':ctr')
if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or KEYS[2] ~= base .. ':att:' .. aid or KEYS[3] ~= base .. ':leases'
  or KEYS[4] ~= base .. ':sys:' .. sys_id or KEYS[5] ~= base .. ':budget_actions'
  or KEYS[6] ~= base .. ':cancel_actions' or KEYS[7] ~= base .. ':sys:' .. sys_id .. ':leases' then
  return redis.error_reply('ERR_BAD_INPUT')
end

if outcome ~= 'succeeded' and outcome ~= 'failed' and outcome ~= 'cancelled' then
  return redis.error_reply('ERR_BAD_OUTCOME')
end
if outcome_class ~= 'passed' and outcome_class ~= 'failed' and outcome_class ~= 'skipped'
  and outcome_class ~= 'cancelled' and outcome_class ~= 'evicted' and outcome_class ~= 'superseded' and outcome_class ~= 'timed_out'
  and outcome_class ~= 'infra_error' and outcome_class ~= 'missing_evidence' then
  return redis.error_reply('ERR_BAD_OUTCOME_CLASS')
end
if (outcome_class == 'passed' and outcome ~= 'succeeded')
  or ((outcome_class == 'failed' or outcome_class == 'timed_out' or outcome_class == 'infra_error' or outcome_class == 'missing_evidence') and outcome ~= 'failed')
  or ((outcome_class == 'skipped' or outcome_class == 'cancelled' or outcome_class == 'evicted' or outcome_class == 'superseded') and outcome ~= 'cancelled') then
  return redis.error_reply('ERR_OUTCOME_CLASS_MISMATCH')
end

local att = redis.call('HMGET', KEYS[2], 'state', 'sys', 'fence', 'lease_exp', 'outcome_reason', 'budget_id', 'measured_usage', 'outcome_class', 'executor_digest', 'measured_duration_ms', 'log_complete', 'cancel_requested', 'outputs_json', 'cache_telemetry', 'summary', 'annotations_json')
local state = att[1]
local holder = att[2]
local current = att[3]
local current_executor_digest = att[9] or ''
local current_measured_duration = att[10] or ''
local current_log_complete = att[11] or ''
local cancel_requested = att[12] or ''
local current_outputs_json = att[13] or ''
local current_cache_telemetry = att[14] or ''
local current_summary = att[15] or ''
local current_annotations_json = att[16] or ''
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
if not current or not current:match('^[1-9]%d*$') or ARGV[2] ~= current then
  return redis.error_reply('ERR_FENCE_MISMATCH')
end
if holder ~= sys_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end

local function snapshot_legacy_budget()
  if not att[6] then
    redis.call('HSET', KEYS[2], 'budget_id', legacy_budget_id)
    return legacy_budget_id
  end
  return att[6]
end

local function queue_settlement()
  if outcome_class == 'cancelled' then
    redis.call('ZREM', KEYS[6], aid)
  end
  snapshot_legacy_budget()
  redis.call('HSET', KEYS[2], 'budget_action', 'settle')
  redis.call('ZADD', KEYS[5], now_ms, aid)
end

if (state == 'succeeded' or state == 'failed' or state == 'cancelled') then
  if state == outcome and att[5] == reason and att[7] == measured_raw and att[8] == outcome_class and current_measured_duration == measured_duration_raw and (log_complete == '' or current_log_complete == log_complete) and (executor_digest == '' or current_executor_digest == executor_digest) and current_outputs_json == outputs_json and (cache_telemetry == '' or current_cache_telemetry == cache_telemetry) and current_summary == summary and current_annotations_json == annotations_json then
    -- Exact terminal replays must converge on the first immutable completion
    -- and may requeue the durable settlement intent after a lost ack.
    queue_settlement()
    return outcome
  end
  return redis.error_reply('ERR_ATTEMPT_STATE')
end
if state ~= 'claimed' and state ~= 'running' then
  return redis.error_reply('ERR_ATTEMPT_STATE')
end
if cancel_requested == '1' and outcome_class ~= 'cancelled' then
  return redis.error_reply('ERR_CANCELLATION_REQUIRED')
end
if not tonumber(att[4]) then
  return redis.error_reply('ERR_NO_LEASE')
end

redis.call('HSET', KEYS[2],
  'state', outcome,
  'completed_ms', now_ms,
  'outcome_reason', reason,
  'outcome_class', outcome_class,
  'measured_usage', measured_raw)
if executor_digest ~= '' then
  redis.call('HSET', KEYS[2], 'executor_digest', executor_digest)
end
if measured_duration_raw ~= '' then
  redis.call('HSET', KEYS[2], 'measured_duration_ms', measured_duration_raw)
end
if log_complete ~= '' then
  redis.call('HSET', KEYS[2], 'log_complete', log_complete)
end
if outputs_json ~= '' then
  redis.call('HSET', KEYS[2], 'outputs_json', outputs_json)
end
if cache_telemetry ~= '' then
  redis.call('HSET', KEYS[2], 'cache_telemetry', cache_telemetry)
end
if summary ~= '' then
  redis.call('HSET', KEYS[2], 'summary', summary)
end
if annotations_json ~= '' then
  redis.call('HSET', KEYS[2], 'annotations_json', annotations_json)
end
redis.call('HINCRBY', KEYS[2], 'revision', 1)
redis.call('HDEL', KEYS[2], 'lease_exp')
redis.call('ZREM', KEYS[3], aid)
redis.call('ZREM', KEYS[7], aid)
queue_settlement()
if redis.call('HGET', KEYS[2], 'capacity_reserved') == '1' then
  local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. sys_id)) or 0
  if reserved_slots > 0 then
    redis.call('HINCRBY', KEYS[1], 'reserved:' .. sys_id, -1)
  end
  redis.call('HDEL', KEYS[2], 'capacity_reserved')
end

local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
if inflight > 0 then
  redis.call('HINCRBY', KEYS[1], 'inflight', -1)
end

if outcome == 'succeeded' then
  redis.call('HSET', KEYS[4], 'err_streak', 0)
elseif outcome == 'failed' then
  redis.call('HINCRBY', KEYS[4], 'err_streak', 1)
end
return outcome
