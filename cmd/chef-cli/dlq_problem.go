package main

import (
	"encoding/json"
	"net/http"
)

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
