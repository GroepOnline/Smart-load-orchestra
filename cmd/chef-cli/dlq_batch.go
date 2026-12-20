package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

func fetchOldestDLQEntries(ctx context.Context, endpoint, subID string, count int) ([]dlqSummaryItem, int, error) {
	entries := make([]dlqSummaryItem, 0)
	totalDepth := 0
	cursor := ""
	seen := map[string]bool{}
	for len(entries) < count {
		remaining := count - len(entries)
		page, err := fetchDLQPage(ctx, endpoint, subID, cursor, remaining, true)
		if err != nil {
			return nil, 0, err
		}
		totalDepth = page.TotalDepth
		for _, item := range page.Items {
			entries = append(entries, item)
			if len(entries) == count {
				break
			}
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return entries, totalDepth, nil
}

func dlqReplayOldest(ctx context.Context, req dlqReplayRequest, stdout, stderr io.Writer) error {
	entries, totalDepth, err := fetchOldestDLQEntries(ctx, req.endpoint, req.subID, req.oldest)
	if err != nil {
		return err
	}
	if req.dryRun {
		ids := make([]string, 0, len(entries))
		for _, item := range entries {
			ids = append(ids, item.EventID)
		}
		return writeJSONLine(stdout, dlqDryRunReport{
			SubscriptionID: req.subID,
			DryRun:         true,
			TotalDepth:     totalDepth,
			Count:          len(entries),
			EventIDs:       ids,
			Items:          entries,
		})
	}
	return executeDLQBatchReplay(ctx, req, entries, stdout, stderr)
}

func decodeDLQProblem(body []byte) *dlqProblem {
	if len(body) == 0 {
		return nil
	}
	var p dlqProblem
	if err := json.Unmarshal(body, &p); err != nil {
		return nil
	}
	if p.Code == "" && p.FailureClass == "" && p.Retryable == nil && p.DownstreamStatus == 0 && p.Title == "" && p.Detail == "" && p.Status == 0 {
		return nil
	}
	return &p
}

func isReplayNotFound(status int, problem *dlqProblem) bool {
	if status != http.StatusNotFound {
		return false
	}
	if problem == nil {
		return false
	}
	if problem.FailureClass != "" {
		return problem.FailureClass == "not_found" && (problem.Code == "" || problem.Code == "ERR_NOT_FOUND")
	}
	return problem.Code == "ERR_NOT_FOUND"
}

func shouldStopOn4xx(status int, problem *dlqProblem) bool {
	if isReplayNotFound(status, problem) {
		return false
	}
	return status >= http.StatusBadRequest && status < http.StatusInternalServerError
}

func buildDLQReplayErrorOutcome(eventID, key string, status int, problem *dlqProblem, replayErr error, notFound bool) dlqReplayOutcome {
	outcome := dlqReplayOutcome{
		EventID:        eventID,
		Status:         "failed",
		StatusCode:     status,
		IdempotencyKey: key,
		Error:          replayErr.Error(),
	}
	if notFound {
		outcome.Status = "not_found"
	}
	if problem != nil {
		outcome.Code = problem.Code
		outcome.FailureClass = problem.FailureClass
		outcome.DownstreamStatus = problem.DownstreamStatus
		outcome.Retryable = problem.Retryable
	}
	if notFound && outcome.FailureClass == "" {
		outcome.FailureClass = "not_found"
	}
	return outcome
}

func executeDLQBatchReplay(ctx context.Context, req dlqReplayRequest, entries []dlqSummaryItem, stdout, stderr io.Writer) error {
	report := dlqBatchReplayReport{
		SubscriptionID: req.subID,
		Requested:      len(entries),
		Results:        make([]dlqReplayOutcome, 0, len(entries)),
	}
	for _, entry := range entries {
		key, err := resolveIdempotencyKey("dlq-replay", entry.EventID, false, "", false)
		if err != nil {
			return err
		}
		status, body, replayErr := postDLQReplay(ctx, req.endpoint, req.subID, entry.EventID, key, true)
		if replayErr == nil {
			report.Accepted++
			report.Results = append(report.Results, dlqReplayOutcome{
				EventID:        entry.EventID,
				Status:         "accepted",
				StatusCode:     status,
				IdempotencyKey: key,
			})
			continue
		}
		problem := decodeDLQProblem(body)
		if isReplayNotFound(status, problem) {
			report.NotFound++
			_, _ = fmt.Fprintf(stderr, "dlq replay warning: %s not found (already drained)\n", entry.EventID)
			report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, true))
			continue
		}
		report.Failed++
		var te *transportError
		if errors.As(replayErr, &te) {
			_, _ = fmt.Fprintf(stderr, "dlq replay transport error for %s: %v\n", entry.EventID, replayErr)
		}
		report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, false))
		if req.stopOn4xx && shouldStopOn4xx(status, problem) {
			report.StoppedOn4xx = true
			break
		}
	}
	if err := writeJSONLine(stdout, report); err != nil {
		return err
	}
	if report.Failed > 0 {
		return fmt.Errorf("dlq replay: %d of %d deliveries failed", report.Failed, len(report.Results))
	}
	return nil
}

func writeJSONLine(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeBody(w, raw)
}
