package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

type dlqErrorPolicy string

const (
	dlqPolicyStopPermanent4xx dlqErrorPolicy = "stop-permanent-4xx"
	dlqPolicyStopAny4xx       dlqErrorPolicy = "stop-any-4xx"
	dlqPolicyStopAll          dlqErrorPolicy = "stop-all"
	dlqPolicyContinue         dlqErrorPolicy = "continue"
)

func parseDLQErrorPolicy(raw string) (dlqErrorPolicy, error) {
	policy := dlqErrorPolicy(strings.TrimSpace(raw))
	switch policy {
	case dlqPolicyStopPermanent4xx, dlqPolicyStopAny4xx, dlqPolicyStopAll, dlqPolicyContinue:
		return policy, nil
	default:
		return "", fmt.Errorf(
			"invalid --on-error %q: want one of %s, %s, %s, %s",
			raw,
			dlqPolicyStopPermanent4xx,
			dlqPolicyStopAny4xx,
			dlqPolicyStopAll,
			dlqPolicyContinue,
		)
	}
}

func resolveDLQErrorPolicy(onErrorRaw string, hasOnError, stopOn4xx, hasStopOn4xx bool) (dlqErrorPolicy, error) {
	if hasOnError && hasStopOn4xx {
		return "", fmt.Errorf("--stop-on-4xx and --on-error cannot be used together; use --on-error instead")
	}
	if hasOnError {
		return parseDLQErrorPolicy(onErrorRaw)
	}
	if hasStopOn4xx {
		if stopOn4xx {
			return dlqPolicyStopAny4xx, nil
		}
		return dlqPolicyContinue, nil
	}
	return dlqPolicyStopPermanent4xx, nil
}

func isRetryableDLQStatus(status int) bool {
	return status == http.StatusRequestTimeout ||
		status == http.StatusTooManyRequests ||
		status >= http.StatusInternalServerError
}

func is4xxStatus(status int) bool {
	return status >= http.StatusBadRequest && status < http.StatusInternalServerError
}

func isPermanent4xxStatus(status int) bool {
	return is4xxStatus(status) && !isRetryableDLQStatus(status)
}

func shouldStopOnError(policy dlqErrorPolicy, status int) (stop, stoppedOn4xx bool) {
	switch policy {
	case dlqPolicyStopPermanent4xx:
		if isPermanent4xxStatus(status) {
			return true, true
		}
	case dlqPolicyStopAny4xx:
		if is4xxStatus(status) {
			return true, true
		}
	case dlqPolicyStopAll:
		return true, is4xxStatus(status)
	case dlqPolicyContinue:
		return false, false
	}
	return false, false
}

func batchCancelCause(ctx context.Context, replayErr error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(replayErr, context.Canceled) {
		return context.Canceled
	}
	return nil
}

func collectRemainingEventIDs(entries []dlqSummaryItem) []string {
	if len(entries) == 0 {
		return nil
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.EventID)
	}
	return ids
}

type dlqBatchReplayController struct {
	req      dlqReplayRequest
	stderr   io.Writer
	replayFn func(ctx context.Context, endpoint, subID, eventID, idemKey string, generatedKey bool) (int, []byte, error)
}

func (c dlqBatchReplayController) recordRemaining(report *dlqBatchReplayReport, remaining []dlqSummaryItem) {
	if len(remaining) == 0 {
		return
	}
	report.Skipped = len(remaining)
	report.RemainingEventIDs = collectRemainingEventIDs(remaining)
}

func (c dlqBatchReplayController) run(ctx context.Context, entries []dlqSummaryItem) (dlqBatchReplayReport, error) {
	policy := c.req.onError
	if policy == "" {
		policy = dlqPolicyStopPermanent4xx
	}
	replay := c.replayFn
	if replay == nil {
		replay = postDLQReplay
	}
	report := dlqBatchReplayReport{
		SubscriptionID: c.req.subID,
		Policy:         policy,
		Requested:      len(entries),
		Results:        make([]dlqReplayOutcome, 0, len(entries)),
	}
	for i, entry := range entries {
		if ctxErr := ctx.Err(); ctxErr != nil {
			report.Canceled = true
			c.recordRemaining(&report, entries[i:])
			return report, fmt.Errorf("dlq replay canceled after %d of %d deliveries: %w", len(report.Results), report.Requested, ctxErr)
		}
		key, err := resolveIdempotencyKey("dlq-replay", entry.EventID, false, "", false)
		if err != nil {
			return report, err
		}
		status, body, replayErr := replay(ctx, c.req.endpoint, c.req.subID, entry.EventID, key, true)
		if replayErr == nil {
			report.Accepted++
			report.Results = append(report.Results, dlqReplayOutcome{
				EventID:        entry.EventID,
				Status:         "accepted",
				StatusCode:     status,
				IdempotencyKey: key,
			})
			if ctxErr := ctx.Err(); ctxErr != nil {
				report.Canceled = true
				c.recordRemaining(&report, entries[i+1:])
				return report, fmt.Errorf("dlq replay canceled after %d of %d deliveries: %w", len(report.Results), report.Requested, ctxErr)
			}
			continue
		}
		problem := decodeDLQProblem(body)
		if isReplayNotFound(status, problem) {
			report.NotFound++
			_, _ = fmt.Fprintf(c.stderr, "dlq replay warning: %s not found (already drained)\n", entry.EventID)
			report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, true))
			continue
		}
		report.Failed++
		var te *transportError
		if errors.As(replayErr, &te) {
			_, _ = fmt.Fprintf(c.stderr, "dlq replay transport error for %s: %v\n", entry.EventID, replayErr)
		}
		report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, false))
		stop, stoppedOn4xx := shouldStopOnError(policy, status)
		if stoppedOn4xx {
			report.StoppedOn4xx = true
		}
		if cancelErr := batchCancelCause(ctx, replayErr); cancelErr != nil {
			report.Canceled = true
			c.recordRemaining(&report, entries[i+1:])
			return report, fmt.Errorf("dlq replay canceled after %d of %d deliveries: %w", len(report.Results), report.Requested, cancelErr)
		}
		if stop {
			report.StoppedOn4xx = stoppedOn4xx
			c.recordRemaining(&report, entries[i+1:])
			break
		}
	}
	if report.Failed > 0 {
		return report, fmt.Errorf("dlq replay: %d of %d deliveries failed", report.Failed, len(report.Results))
	}
	return report, nil
}
