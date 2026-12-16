package insight

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Parse decodes one payload in the named source format. SourceAuto sniffs the
// payload shape; every other source expects that provider's JSON envelope.
func Parse(source Source, data []byte) ([]Event, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("empty error payload")
	}
	switch source {
	case SourceAuto:
		return ParseAuto(data)
	case SourceAlert:
		return parseAlertmanager(data)
	case SourceWorkflow:
		return parseWorkflow(data)
	case SourceSentry:
		return parseSentry(data)
	case SourceLog:
		return parseLogs(data)
	default:
		return nil, fmt.Errorf("unsupported input source %q", source)
	}
}

// ParseAuto detects the payload format from its top-level keys. A JSON array is
// parsed element by element; NDJSON log streams are parsed line by line.
func ParseAuto(data []byte) ([]Event, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("empty error payload")
	}
	if data[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, fmt.Errorf("decode JSON array: %w", err)
		}
		var events []Event
		for index, item := range items {
			parsed, err := parseAutoObject(item)
			if err != nil {
				return nil, fmt.Errorf("array item %d: %w", index, err)
			}
			events = append(events, parsed...)
		}
		return events, nil
	}
	if data[0] == '{' {
		return parseAutoObject(data)
	}
	return parseLogs(data)
}

func parseAutoObject(data []byte) ([]Event, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err != nil {
		return nil, fmt.Errorf("decode JSON object: %w", err)
	}
	if len(probe["client_payload"]) > 0 {
		return ParseAuto(probe["client_payload"])
	}
	parser := detectObjectParser(probe)
	if parser == nil {
		return nil, errors.New("unrecognised error payload; pass an explicit --input source")
	}
	return parser(data)
}

type objectParser func([]byte) ([]Event, error)

func detectObjectParser(probe map[string]json.RawMessage) objectParser {
	switch {
	case hasProbeKey(probe, "alerts"):
		return parseAlertmanager
	case isWorkflowProbe(probe):
		return parseWorkflow
	case isSentryProbe(probe):
		return parseSentry
	case hasAnyProbeKey(probe, "level", "severity", "msg", "message"):
		return parseLogs
	default:
		return nil
	}
}

func hasProbeKey(probe map[string]json.RawMessage, key string) bool {
	return len(probe[key]) > 0
}

func hasAnyProbeKey(probe map[string]json.RawMessage, keys ...string) bool {
	for _, key := range keys {
		if hasProbeKey(probe, key) {
			return true
		}
	}
	return false
}

func isWorkflowProbe(probe map[string]json.RawMessage) bool {
	if hasAnyProbeKey(probe, "workflow_run", "workflow_runs", "head_sha", "head_branch", "run_attempt") {
		return true
	}
	return hasAnyProbeKey(probe, "id", "name", "conclusion") &&
		hasProbeKey(probe, "id") && hasProbeKey(probe, "name") && hasProbeKey(probe, "conclusion")
}

func isSentryProbe(probe map[string]json.RawMessage) bool {
	if hasAnyProbeKey(probe, "issues", "culprit", "permalink") {
		return true
	}
	if !hasProbeKey(probe, "data") {
		return false
	}
	var envelope struct {
		Data struct {
			Issue *sentryIssue `json:"issue"`
		} `json:"data"`
	}
	raw, err := json.Marshal(probe)
	if err != nil {
		return false
	}
	return json.Unmarshal(raw, &envelope) == nil && envelope.Data.Issue != nil
}

type alertmanagerPayload struct {
	Version string              `json:"version"`
	Status  string              `json:"status"`
	Alerts  []alertmanagerAlert `json:"alerts"`
}

type alertmanagerAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     string            `json:"startsAt"`
	EndsAt       string            `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

func parseAlertmanager(data []byte) ([]Event, error) {
	var payload alertmanagerPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("decode Alertmanager payload: %w", err)
	}
	if payload.Alerts == nil {
		return nil, errors.New("alertmanager payload has no alerts array")
	}
	events := make([]Event, 0, len(payload.Alerts))
	for _, alert := range payload.Alerts {
		if strings.EqualFold(alert.Status, "resolved") || strings.EqualFold(payload.Status, "resolved") {
			continue
		}
		alertname := strings.TrimSpace(alert.Labels["alertname"])
		if alertname == "" {
			continue
		}
		message := strings.TrimSpace(alert.Annotations["summary"])
		description := strings.TrimSpace(alert.Annotations["description"])
		if message == "" {
			message = description
		}
		if message == "" {
			message = alertname
		}
		fields := map[string]string{
			"alert":       alertname,
			"description": description,
			"instance":    alert.Labels["instance"],
			"job":         alert.Labels["job"],
			"severity":    alert.Labels["severity"],
			"status":      alert.Status,
		}
		if component := alert.Labels["component"]; component != "" {
			fields["component"] = component
		}
		events = append(events, Event{
			Source:     SourceAlert,
			ID:         alertID(alert),
			Signal:     alertname,
			Component:  alert.Labels["component"],
			Severity:   ParseSeverity(alert.Labels["severity"]),
			Message:    message,
			Link:       alert.GeneratorURL,
			OccurredAt: parseTimestamp(alert.StartsAt),
			Fields:     fields,
		})
	}
	return normalizeParsed(events), nil
}

func alertID(alert alertmanagerAlert) string {
	if alert.Fingerprint == "" {
		return ""
	}
	return "alert:" + alert.Fingerprint + ":" + alert.StartsAt
}

type workflowEnvelope struct {
	Action     string `json:"action"`
	Repository struct {
		FullName string `json:"full_name"`
		HTMLURL  string `json:"html_url"`
	} `json:"repository"`
	WorkflowRun  *workflowRun  `json:"workflow_run"`
	WorkflowRuns []workflowRun `json:"workflow_runs"`
}

type workflowRun struct {
	ID              int64         `json:"id"`
	Name            string        `json:"name"`
	DisplayTitle    string        `json:"display_title"`
	HeadBranch      string        `json:"head_branch"`
	HeadSHA         string        `json:"head_sha"`
	HTMLURL         string        `json:"html_url"`
	Conclusion      string        `json:"conclusion"`
	RunAttempt      int           `json:"run_attempt"`
	Event           string        `json:"event"`
	CreatedAt       string        `json:"created_at"`
	UpdatedAt       string        `json:"updated_at"`
	Jobs            []workflowJob `json:"jobs"`
	JobsComplete    *bool         `json:"jobs_complete"`
	SentinelTrusted bool          `json:"sentinel_trusted"`
}

func optionalEvidenceBool(raw json.RawMessage) *bool {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value bool
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil
	}
	return &value
}

func evidenceBool(raw json.RawMessage) bool {
	value := optionalEvidenceBool(raw)
	return value != nil && *value
}

func (run *workflowRun) UnmarshalJSON(data []byte) error {
	var wire struct {
		ID              int64           `json:"id"`
		Name            string          `json:"name"`
		DisplayTitle    string          `json:"display_title"`
		HeadBranch      string          `json:"head_branch"`
		HeadSHA         string          `json:"head_sha"`
		HTMLURL         string          `json:"html_url"`
		Conclusion      string          `json:"conclusion"`
		RunAttempt      int             `json:"run_attempt"`
		Event           string          `json:"event"`
		CreatedAt       string          `json:"created_at"`
		UpdatedAt       string          `json:"updated_at"`
		Jobs            []workflowJob   `json:"jobs"`
		JobsComplete    json.RawMessage `json:"jobs_complete"`
		SentinelTrusted json.RawMessage `json:"sentinel_trusted"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*run = workflowRun{
		ID:              wire.ID,
		Name:            wire.Name,
		DisplayTitle:    wire.DisplayTitle,
		HeadBranch:      wire.HeadBranch,
		HeadSHA:         wire.HeadSHA,
		HTMLURL:         wire.HTMLURL,
		Conclusion:      wire.Conclusion,
		RunAttempt:      wire.RunAttempt,
		Event:           wire.Event,
		CreatedAt:       wire.CreatedAt,
		UpdatedAt:       wire.UpdatedAt,
		Jobs:            wire.Jobs,
		JobsComplete:    optionalEvidenceBool(wire.JobsComplete),
		SentinelTrusted: evidenceBool(wire.SentinelTrusted),
	}
	return nil
}

type workflowJob struct {
	ID          int64          `json:"id"`
	Name        string         `json:"name"`
	Conclusion  string         `json:"conclusion"`
	HTMLURL     string         `json:"html_url"`
	StartedAt   string         `json:"started_at"`
	CompletedAt string         `json:"completed_at"`
	Steps       []workflowStep `json:"steps"`
}

type workflowStep struct {
	Name       string `json:"name"`
	Number     int    `json:"number"`
	Conclusion string `json:"conclusion"`
}

func parseWorkflow(data []byte) ([]Event, error) {
	var envelope workflowEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		var runs []workflowRun
		if arrayErr := json.Unmarshal(data, &runs); arrayErr != nil {
			return nil, fmt.Errorf("decode workflow payload: %w", err)
		}
		envelope.WorkflowRuns = runs
	}
	if envelope.Action != "" && envelope.Action != "completed" {
		return nil, nil
	}
	runs := envelope.WorkflowRuns
	if envelope.WorkflowRun != nil {
		runs = append(runs, *envelope.WorkflowRun)
	}
	if len(runs) == 0 {
		var single workflowRun
		if err := json.Unmarshal(data, &single); err != nil {
			return nil, fmt.Errorf("decode workflow run: %w", err)
		}
		runs = []workflowRun{single}
	}
	var events []Event
	for _, run := range runs {
		if run.ID == 0 && run.Name == "" {
			continue
		}
		if !workflowFailed(run.Conclusion) {
			continue
		}
		events = append(events, runEvents(run, envelope.Repository.FullName)...)
	}
	return normalizeParsed(events), nil
}

func workflowFailed(conclusion string) bool {
	switch strings.ToLower(conclusion) {
	case "failure", "timed_out", "startup_failure", "action_required":
		return true
	default:
		return false
	}
}

func isDraftVerificationSentinelJob(run workflowRun, job workflowJob) bool {
	sentinelShape := (run.Name == "Milestone verification" && job.Name == "verify") ||
		(run.Name == "Hygiene Gates" && job.Name == "Structural hygiene")
	return sentinelShape &&
		run.Event == "pull_request" &&
		hasExactFailedStep(job.Steps, "Reject draft pull request")
}

func runEvents(run workflowRun, repository string) []Event {
	severity := SeverityError
	if run.Event == "schedule" {
		severity = SeverityWarning
	}
	runKey := strconv.FormatInt(run.ID, 10)
	if run.ID == 0 {
		runKey = hashText(run.Name + "|" + run.HeadSHA + "|" + run.HeadBranch)[:12]
	}
	fields := map[string]string{
		"workflow":    run.Name,
		"branch":      run.HeadBranch,
		"commit":      shortSHA(run.HeadSHA),
		"conclusion":  run.Conclusion,
		"run_url":     run.HTMLURL,
		"run_attempt": strconv.Itoa(run.RunAttempt),
		"trigger":     run.Event,
	}
	if repository != "" {
		fields["repository"] = repository
	}
	failedJobs := 0
	draftSentinel := false
	jobsComplete := run.JobsComplete != nil && *run.JobsComplete
	var events []Event
	for _, job := range run.Jobs {
		if !workflowFailed(job.Conclusion) {
			continue
		}
		if isDraftVerificationSentinelJob(run, job) {
			// Sentinel failures are never product evidence themselves. Trusted complete
			// evidence suppresses the deliberate admission rejection. Without that proof,
			// the run-level fallback remains visible when the sentinel is the only failure;
			// a genuine job failure already keeps the run visible, so the non-actionable
			// sentinel must not add a second event.
			if jobsComplete && run.SentinelTrusted {
				draftSentinel = true
			}
			continue
		}
		failedJobs++
		jobKey := strconv.FormatInt(job.ID, 10)
		if job.ID == 0 {
			jobKey = hashText(job.Name)[:12]
		}
		jobFields := copyFields(fields)
		jobFields["job"] = job.Name
		jobFields["job_conclusion"] = job.Conclusion
		if steps := failedStepNames(job.Steps); steps != "" {
			jobFields["failed_steps"] = steps
		}
		events = append(events, Event{
			Source:     SourceWorkflow,
			ID:         fmt.Sprintf("workflow-run:%s:job:%s", runKey, jobKey),
			Signal:     strings.TrimSpace(run.Name + " / " + job.Name),
			Severity:   severity,
			Message:    fmt.Sprintf("job %q failed in %s", job.Name, run.Name),
			Link:       firstNonEmpty(job.HTMLURL, run.HTMLURL),
			OccurredAt: firstTime(job.CompletedAt, job.StartedAt, run.UpdatedAt),
			Fields:     jobFields,
		})
	}
	if failedJobs == 0 && !draftSentinel {
		events = append(events, Event{
			Source:     SourceWorkflow,
			ID:         fmt.Sprintf("workflow-run:%s:attempt:%d", runKey, run.RunAttempt),
			Signal:     run.Name,
			Severity:   severity,
			Message:    fmt.Sprintf("%s failed", run.Name),
			Link:       run.HTMLURL,
			OccurredAt: firstTime(run.UpdatedAt, run.CreatedAt),
			Fields:     fields,
		})
	}
	return events
}

func hasExactFailedStep(steps []workflowStep, want string) bool {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		if workflowFailed(step.Conclusion) {
			names = append(names, step.Name)
		}
	}
	return len(names) == 1 && names[0] == want
}

func failedStepNames(steps []workflowStep) string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		if workflowFailed(step.Conclusion) && strings.TrimSpace(step.Name) != "" {
			names = append(names, strings.TrimSpace(step.Name))
		}
	}
	return strings.Join(names, ",")
}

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

func parseLogs(data []byte) ([]Event, error) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var events []Event
	line := 0
	for scanner.Scan() {
		line++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var object map[string]any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&object); err != nil {
			return nil, fmt.Errorf("log line %d: %w", line, err)
		}
		event, ok := logEvent(object, string(raw))
		if ok {
			events = append(events, event)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read error logs: %w", err)
	}
	return normalizeParsed(events), nil
}

func normalizeParsed(events []Event) []Event {
	for index := range events {
		if component := normalizeComponent(events[index].Component); component != "" {
			events[index].Component = component
		} else {
			events[index].Component = inferComponent(events[index])
		}
		if events[index].Count < 1 {
			events[index].Count = 1
		}
	}
	return events
}

func logEvent(object map[string]any, raw string) (Event, bool) {
	fields := lowerKeys(object)
	level := textValue(fields["level"])
	if level == "" {
		level = textValue(fields["severity"])
	}
	if level == "" {
		level = textValue(fields["lvl"])
	}
	severity := ParseSeverity(level)
	if severity < SeverityError {
		return Event{}, false
	}
	message := firstText(fields, "msg", "message", "error")
	signal := firstText(fields, "logger", "component", "service", "scope", "subsystem")
	if signal == "" {
		signal = "runtime-log"
	}
	message = firstNonEmpty(message, signal+" emitted an error without a message")
	event := Event{
		Source:     SourceLog,
		ID:         "log:" + hashText(raw)[:16],
		Signal:     signal,
		Component:  firstText(fields, "component", "service"),
		Severity:   severity,
		Message:    message,
		Link:       firstText(fields, "url", "request_url"),
		TraceID:    traceID(fields),
		OccurredAt: parseTimestampValue(fields["time"]),
		Fields:     logFields(fields),
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = parseTimestampValue(fields["ts"])
	}
	return event, true
}

func logFields(fields map[string]any) map[string]string {
	skip := map[string]bool{
		"level": true, "lvl": true, "severity": true, "msg": true, "message": true,
		"time": true, "ts": true, "timestamp": true, "@timestamp": true,
		"trace_id": true, "traceid": true, "traceparent": true,
		"logger": true, "component": true, "service": true, "scope": true, "subsystem": true,
		"error": true, "url": true, "request_url": true,
	}
	result := map[string]string{}
	for key, value := range fields {
		if skip[key] || isSensitiveKey(key) {
			if isSensitiveKey(key) {
				result[key] = "[REDACTED]"
			}
			continue
		}
		text := textValue(value)
		if text != "" {
			result[key] = truncateRunes(text, fieldLimit)
		}
	}
	return result
}

func traceID(fields map[string]any) string {
	for _, key := range []string{"trace_id", "traceid", "traceparent"} {
		value := textValue(fields[key])
		if value == "" {
			continue
		}
		parts := strings.Split(value, "-")
		if key == "traceparent" && len(parts) == 4 {
			return parts[1]
		}
		return value
	}
	return ""
}

func lowerKeys(object map[string]any) map[string]any {
	result := make(map[string]any, len(object))
	for key, value := range object {
		result[strings.ToLower(key)] = value
	}
	return result
}

func firstText(fields map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := textValue(fields[key]); value != "" {
			return value
		}
	}
	return ""
}

func textValue(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case json.Number:
		return typed.String()
	case bool:
		return strconv.FormatBool(typed)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return ""
		}
		return string(encoded)
	}
}

var sensitiveFragments = []string{
	"token", "secret", "password", "authorization", "apikey", "dsn",
	"privatekey", "jwt", "cookie", "credential",
}

func isSensitiveKey(key string) bool {
	normalized := strings.NewReplacer("_", "", "-", "", ".", "").Replace(strings.ToLower(key))
	for _, fragment := range sensitiveFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

func parseTimestamp(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z0700"} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

func parseTimestampValue(value any) time.Time {
	switch typed := value.(type) {
	case string:
		return parseTimestamp(typed)
	case json.Number:
		return unixTimestamp(typed.String())
	case float64:
		return unixTimestamp(strconv.FormatFloat(typed, 'f', -1, 64))
	default:
		return time.Time{}
	}
}

func unixTimestamp(raw string) time.Time {
	number, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return time.Time{}
	}
	if number > 1e12 {
		return time.UnixMilli(int64(number)).UTC()
	}
	return time.Unix(int64(number), 0).UTC()
}

func firstTime(values ...string) time.Time {
	for _, value := range values {
		if parsed := parseTimestamp(value); !parsed.IsZero() {
			return parsed
		}
	}
	return time.Time{}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func copyFields(fields map[string]string) map[string]string {
	copied := make(map[string]string, len(fields)+2)
	for key, value := range fields {
		copied[key] = value
	}
	return copied
}

func hashText(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}
