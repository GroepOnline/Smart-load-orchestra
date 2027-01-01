// Package approvalgate implements reusable approval-gate context loading,
// formatting, confirmation, and legacy approval lookup for chef-cli.
package approvalgate

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	maxDownstreamPages          = 5
	downstreamPageLimit         = 100
	maxPendingApprovalScanPages = 5
	pendingApprovalScanLimit    = 100
)

// GetFunc performs an authenticated GET request for a control-plane path and
// returns the HTTP status code and response body.
type GetFunc func(ctx context.Context, path string) (int, []byte, error)

// EdgeView summarizes one upstream or downstream DAG edge for operator review.
type EdgeView struct {
	JobID        string
	State        string
	AllowFailure bool
	Status       string
}

// GateContext holds workflow and DAG context for a job:approval_gate decision.
type GateContext struct {
	Job                 *domain.Job
	Upstream            []EdgeView
	Downstream          []EdgeView
	DownstreamTruncated bool
	Warnings            []string
}

type jobListRecord struct {
	ID        string                 `json:"id"`
	State     string                 `json:"state"`
	DependsOn []domain.JobDependency `json:"depends_on,omitempty"`
}

type jobListPage struct {
	Items      []jobListRecord `json:"items"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

// FetchJob retrieves a full Job record by ID. Returns (zero, false, nil) on 404.
func FetchJob(ctx context.Context, get GetFunc, jobID string) (domain.Job, bool, error) {
	path := "/v1/control/jobs/" + url.PathEscape(jobID)
	status, body, err := get(ctx, path)
	if err != nil {
		return domain.Job{}, false, err
	}
	if status == http.StatusNotFound {
		return domain.Job{}, false, nil
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return domain.Job{}, false, fmt.Errorf("GET %s returned HTTP %d", path, status)
	}
	var job domain.Job
	if err := json.Unmarshal(body, &job); err != nil {
		return domain.Job{}, false, fmt.Errorf("decode job %s: %w", jobID, err)
	}
	return job, true, nil
}

// LoadContext loads tenant, trigger_context, upstream states, and bounded
// downstream dependents for an approval_gate job. Partial lookup failures are
// recorded in Warnings rather than aborting context collection.
func LoadContext(ctx context.Context, get GetFunc, jobID string, prefetched *domain.Job) *GateContext {
	gctx := &GateContext{}
	var job domain.Job
	if prefetched != nil {
		job = *prefetched
	} else {
		fetched, found, err := FetchJob(ctx, get, jobID)
		if err != nil {
			gctx.Warnings = append(gctx.Warnings, fmt.Sprintf("unable to load gate job %s: %v", jobID, err))
			return gctx
		}
		if !found {
			gctx.Warnings = append(gctx.Warnings, fmt.Sprintf("gate job %s not found", jobID))
			return gctx
		}
		job = fetched
	}
	gctx.Job = &job
	gctx.Upstream = loadUpstream(ctx, get, job.DependsOn, &gctx.Warnings)
	downstream, truncated, err := fetchBoundedDownstream(ctx, get, job.TenantID, job.ID)
	if err != nil {
		gctx.Warnings = append(gctx.Warnings, fmt.Sprintf("unable to load downstream dependent jobs: %v", err))
		return gctx
	}
	gctx.Downstream = downstream
	gctx.DownstreamTruncated = truncated
	if truncated {
		gctx.Warnings = append(gctx.Warnings, fmt.Sprintf("downstream job scan reached the %d-page bound; additional waiting jobs may exist", maxDownstreamPages))
	}
	return gctx
}

func loadUpstream(ctx context.Context, get GetFunc, deps []domain.JobDependency, warnings *[]string) []EdgeView {
	upstream := make([]EdgeView, 0, len(deps))
	for _, dep := range deps {
		up, found, err := FetchJob(ctx, get, dep.JobID)
		state := "missing"
		if err != nil {
			state = "unknown"
			*warnings = append(*warnings, fmt.Sprintf("unable to load upstream job %s: %v", dep.JobID, err))
		} else if found {
			state = string(up.State)
		}
		upstream = append(upstream, EdgeView{
			JobID:        dep.JobID,
			State:        state,
			AllowFailure: dep.AllowFailure,
			Status:       classifyUpstreamStatus(state, dep.AllowFailure),
		})
	}
	return upstream
}

func classifyUpstreamStatus(state string, allowFailure bool) string {
	switch state {
	case string(domain.JobSucceeded):
		return "satisfied"
	case string(domain.JobFailed), string(domain.JobCancelled), "missing":
		if allowFailure {
			return "satisfied (allow_failure)"
		}
		return "blocking"
	default:
		return "waiting"
	}
}

func fetchBoundedDownstream(ctx context.Context, get GetFunc, tenantID, targetJobID string) ([]EdgeView, bool, error) {
	var downstream []EdgeView
	cursor := ""
	seen := map[string]bool{}
	for range maxDownstreamPages {
		q := url.Values{}
		if tenantID != "" {
			q.Set("tenant_id", tenantID)
		}
		q.Set("limit", strconv.Itoa(downstreamPageLimit))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		path := "/v1/control/jobs?" + q.Encode()
		status, body, err := get(ctx, path)
		if err != nil {
			return nil, false, err
		}
		if status < http.StatusOK || status >= http.StatusMultipleChoices {
			return nil, false, fmt.Errorf("GET /v1/control/jobs returned HTTP %d", status)
		}
		var page jobListPage
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, false, fmt.Errorf("decode jobs list: %w", err)
		}
		for _, item := range page.Items {
			for _, dep := range item.DependsOn {
				if dep.JobID == targetJobID {
					downstream = append(downstream, EdgeView{
						JobID:        item.ID,
						State:        item.State,
						AllowFailure: dep.AllowFailure,
					})
					break
				}
			}
		}
		if page.NextCursor == "" || page.NextCursor == cursor || seen[page.NextCursor] {
			return downstream, false, nil
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return downstream, true, nil
}

// ResolveGateJobApproval fetches jobID, verifies it is an approval_gate job in
// awaiting_approval, and returns the job along with its resolved approval ID.
func ResolveGateJobApproval(ctx context.Context, get GetFunc, jobID string) (domain.Job, string, error) {
	job, found, err := FetchJob(ctx, get, jobID)
	if err != nil {
		return domain.Job{}, "", err
	}
	if !found {
		return domain.Job{}, "", fmt.Errorf("job %s not found", jobID)
	}
	if !job.IsApprovalGate() || job.State != domain.JobAwaitingApproval {
		return domain.Job{}, "", fmt.Errorf("job %s (kind=%q, state=%q) must be an approval_gate in awaiting_approval", jobID, job.Kind, job.State)
	}
	aprID, err := ResolveApprovalID(ctx, get, job)
	if err != nil {
		return domain.Job{}, "", err
	}
	return job, aprID, nil
}

// ResolveApprovalID returns job.ApprovalID when present, or falls back to
// scanning bounded pages of pending approvals for a matching job:approval_gate.
func ResolveApprovalID(ctx context.Context, get GetFunc, job domain.Job) (string, error) {
	if job.ApprovalID != nil && strings.TrimSpace(*job.ApprovalID) != "" {
		return strings.TrimSpace(*job.ApprovalID), nil
	}
	cursor := ""
	seen := map[string]bool{}
	for range maxPendingApprovalScanPages {
		q := url.Values{}
		q.Set("status", string(domain.ApprovalPending))
		q.Set("limit", strconv.Itoa(pendingApprovalScanLimit))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		path := "/v1/control/approvals?" + q.Encode()
		status, body, err := get(ctx, path)
		if err != nil {
			return "", fmt.Errorf("fallback lookup of pending approval for job %s: %w", job.ID, err)
		}
		if status < http.StatusOK || status >= http.StatusMultipleChoices {
			return "", fmt.Errorf("fallback lookup of pending approval for job %s returned HTTP %d", job.ID, status)
		}
		var page struct {
			Items      []domain.Approval `json:"items"`
			NextCursor string            `json:"next_cursor,omitempty"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return "", fmt.Errorf("decode approvals list: %w", err)
		}
		for _, item := range page.Items {
			if item.Action == domain.ApprovalJobGate && item.ResourceID == job.ID {
				return item.ID, nil
			}
		}
		if page.NextCursor == "" || page.NextCursor == cursor || seen[page.NextCursor] {
			return "", fmt.Errorf("no pending approval found for job %s", job.ID)
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return "", fmt.Errorf("no pending approval found for job %s within %d pages", job.ID, maxPendingApprovalScanPages)
}

// PreviewAndConfirm loads optional approval-gate context, prints the preview,
// and prompts for interactive confirmation when required.
func PreviewAndConfirm(ctx context.Context, get GetFunc, verb string, current domain.Approval, prefetchedJob *domain.Job, yes, dryRun bool, stdin io.Reader, stderr io.Writer) error {
	var gateCtx *GateContext
	if current.Action == domain.ApprovalJobGate {
		gateCtx = LoadContext(ctx, get, current.ResourceID, prefetchedJob)
	}
	if err := PrintPreview(stderr, current, gateCtx); err != nil {
		return err
	}
	if (!yes || (gateCtx != nil && len(gateCtx.Warnings) > 0)) && !dryRun {
		return ConfirmDecision(stdin, stderr, verb, current, gateCtx)
	}
	return nil
}

// PrintPreview writes the approval gate preview and optional workflow/DAG context.
func PrintPreview(w io.Writer, a domain.Approval, gctx *GateContext) error {
	consumed := "no"
	if a.Consumption != nil {
		consumed = "yes"
	}
	if _, err := fmt.Fprintf(w,
		"Approval gate preview:\n  id:          %s\n  action:      %s\n  resource_id: %s\n  status:      %s\n  revision:    rev-%d\n  consumed:    %s\n",
		a.ID, a.Action, a.ResourceID, a.Status, a.Revision, consumed,
	); err != nil {
		return err
	}
	return printContext(w, gctx)
}

// ConfirmDecision prompts the operator for [y/N] confirmation on stderr.
func ConfirmDecision(stdin io.Reader, stderr io.Writer, verb string, a domain.Approval, gctx *GateContext) error {
	titleVerb := strings.ToUpper(verb[:1]) + verb[1:]
	if gctx != nil && len(gctx.Warnings) > 0 {
		if _, err := fmt.Fprintln(stderr, "WARNING: approval gate context is incomplete; review warnings above before continuing."); err != nil {
			return err
		}
	}
	tenantPart := ""
	if gctx != nil && gctx.Job != nil && gctx.Job.TenantID != "" {
		tenantPart = fmt.Sprintf(", tenant=%s", gctx.Job.TenantID)
	}
	if _, err := fmt.Fprintf(stderr, "%s approval %s (action=%s, resource_id=%s%s, rev-%d)? [y/N]: ", titleVerb, a.ID, a.Action, a.ResourceID, tenantPart, a.Revision); err != nil {
		return err
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("approval %s aborted by operator", verb)
	}
	return nil
}

func formatTriggerContext(tc *domain.TriggerContext) string {
	if tc == nil {
		return "(none)"
	}
	parts := make([]string, 0, 8)
	if tc.Source != "" {
		parts = append(parts, "source="+string(tc.Source))
	}
	if tc.TriggerID != "" {
		parts = append(parts, "trigger_id="+tc.TriggerID)
	}
	if tc.ScheduleID != "" {
		parts = append(parts, "schedule_id="+tc.ScheduleID)
	}
	if tc.EventType != "" {
		parts = append(parts, "event_type="+tc.EventType)
	}
	if tc.RawSource != "" {
		parts = append(parts, "raw_source="+tc.RawSource)
	}
	if tc.Subject != "" {
		parts = append(parts, "subject="+tc.Subject)
	}
	if tc.Label != "" {
		parts = append(parts, "label="+tc.Label)
	}
	if len(tc.Labels) > 0 {
		keys := make([]string, 0, len(tc.Labels))
		for k := range tc.Labels {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		pairs := make([]string, 0, len(keys))
		for _, k := range keys {
			pairs = append(pairs, k+"="+tc.Labels[k])
		}
		parts = append(parts, "labels=["+strings.Join(pairs, ", ")+"]")
	}
	if len(parts) == 0 {
		return "(none)"
	}
	return strings.Join(parts, " ")
}

func printContext(w io.Writer, gctx *GateContext) error {
	if gctx == nil {
		return nil
	}
	if gctx.Job != nil {
		if _, err := fmt.Fprintf(w, "  tenant_id:   %s\n  job_state:   %s\n  trigger:     %s\n",
			gctx.Job.TenantID, gctx.Job.State, formatTriggerContext(gctx.Job.TriggerContext)); err != nil {
			return err
		}
		if err := printEdges(w, "upstream", gctx.Upstream, true, false); err != nil {
			return err
		}
		if err := printEdges(w, "downstream", gctx.Downstream, false, gctx.DownstreamTruncated); err != nil {
			return err
		}
	}
	if len(gctx.Warnings) > 0 {
		if _, err := fmt.Fprintln(w, "  warnings:"); err != nil {
			return err
		}
		for _, warn := range gctx.Warnings {
			if _, err := fmt.Fprintf(w, "    - %s\n", warn); err != nil {
				return err
			}
		}
	}
	return nil
}

func printEdges(w io.Writer, label string, edges []EdgeView, withStatus, truncated bool) error {
	if _, err := fmt.Fprintf(w, "  %s (%d):\n", label, len(edges)); err != nil {
		return err
	}
	if len(edges) == 0 {
		if _, err := fmt.Fprintln(w, "    (none)"); err != nil {
			return err
		}
	}
	for _, edge := range edges {
		if withStatus {
			if _, err := fmt.Fprintf(w, "    - %s  state=%s  allow_failure=%t  status=%s\n",
				edge.JobID, edge.State, edge.AllowFailure, edge.Status); err != nil {
				return err
			}
			continue
		}
		if _, err := fmt.Fprintf(w, "    - %s  state=%s  allow_failure=%t\n",
			edge.JobID, edge.State, edge.AllowFailure); err != nil {
			return err
		}
	}
	if truncated {
		if _, err := fmt.Fprintln(w, "    ... (truncated)"); err != nil {
			return err
		}
	}
	return nil
}
