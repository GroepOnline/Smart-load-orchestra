package insight

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type sentryEnvelope struct {
	Action string `json:"action"`
	Data   struct {
		Issue *sentryIssue `json:"issue"`
	} `json:"data"`
	Issues []sentryIssue `json:"issues"`
}

type sentryIssue struct {
	ID        string          `json:"id"`
	Title     string          `json:"title"`
	Culprit   string          `json:"culprit"`
	Level     string          `json:"level"`
	Status    string          `json:"status"`
	Permalink string          `json:"permalink"`
	Count     json.RawMessage `json:"count"`
	FirstSeen string          `json:"firstSeen"`
	LastSeen  string          `json:"lastSeen"`
	Metadata  struct {
		Type  string `json:"type"`
		Value string `json:"value"`
	} `json:"metadata"`
	Project struct {
		Slug string `json:"slug"`
	} `json:"project"`
}

func parseSentry(data []byte) ([]Event, error) {
	var envelope sentryEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		var issues []sentryIssue
		if arrayErr := json.Unmarshal(data, &issues); arrayErr != nil {
			return nil, fmt.Errorf("decode Sentry payload: %w", err)
		}
		envelope.Issues = issues
	}
	if envelope.Action == "resolved" || envelope.Action == "ignored" || envelope.Action == "assigned" {
		return nil, nil
	}
	issues := envelope.Issues
	if envelope.Data.Issue != nil {
		issues = append(issues, *envelope.Data.Issue)
	}
	if len(issues) == 0 {
		var single sentryIssue
		if err := json.Unmarshal(data, &single); err != nil {
			return nil, fmt.Errorf("decode Sentry issue: %w", err)
		}
		issues = []sentryIssue{single}
	}
	var events []Event
	for _, issue := range issues {
		if sentryClosed(issue.Status) {
			continue
		}
		message := issue.Title
		if issue.Metadata.Value != "" && !strings.Contains(message, issue.Metadata.Value) {
			message = strings.TrimSpace(message + ": " + issue.Metadata.Value)
		}
		if message == "" {
			continue
		}
		fields := map[string]string{
			"issue_id":   issue.ID,
			"culprit":    issue.Culprit,
			"level":      issue.Level,
			"status":     issue.Status,
			"first_seen": issue.FirstSeen,
			"project":    issue.Project.Slug,
			"count":      rawCount(issue.Count),
		}
		events = append(events, Event{
			Source:     SourceSentry,
			ID:         "sentry:" + issue.ID,
			Signal:     firstNonEmpty(issue.Culprit, issue.Title),
			Severity:   ParseSeverity(issue.Level),
			Message:    message,
			Link:       issue.Permalink,
			OccurredAt: firstTime(issue.LastSeen, issue.FirstSeen),
			Count:      parseCount(issue.Count),
			Fields:     fields,
		})
	}
	return normalizeParsed(events), nil
}

func sentryClosed(status string) bool {
	switch strings.ToLower(status) {
	case "resolved", "ignored", "muted":
		return true
	default:
		return false
	}
}

func rawCount(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text
	}
	return string(raw)
}

func parseCount(raw json.RawMessage) int {
	text := rawCount(raw)
	value, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil || value < 1 {
		return 1
	}
	return value
}
