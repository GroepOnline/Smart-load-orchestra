package mcpadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	maxMCPApprovalGateDownstreamPages  = 5
	mcpApprovalGateDownstreamPageLimit = 100
	maxMCPPendingApprovalScanPages     = 5
	mcpPendingApprovalScanPageLimit    = 100
)

func approvalGateTools() []ToolDef {
	return []ToolDef{
		{
			Name:        "inspect_approval_gate",
			Description: "Inspect a paused approval_gate job with its linked approval, ETag, trigger_context, and upstream/downstream DAG neighbors.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"job_id": map[string]any{"type": "string", "description": "Approval gate job identifier (job_...)."},
			}, "job_id"),
			Handler: handleInspectApprovalGate,
		},
		{
			Name:        "decide_job_approval_gate",
			Description: "Approve or reject a paused approval_gate job by job_id (requires control:approve and If-Match ETag).",
			Scope:       ScopeApprove,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"job_id":          map[string]any{"type": "string", "description": "Approval gate job identifier (job_...)."},
				"decision":        map[string]any{"type": "string", "enum": []string{"approve", "reject"}, "description": "Decision to apply (approve or reject)."},
				"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition of the linked approval (e.g. \"rev-1\")."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without mutating."},
			}, "job_id", "decision", "if_match"),
			Handler: handleDecideJobApprovalGate,
		},
	}
}

type approvalGateJobRecord struct {
	ID             string         `json:"id"`
	Kind           string         `json:"kind,omitempty"`
	TenantID       string         `json:"tenant_id"`
	State          string         `json:"state"`
	ApprovalID     *string        `json:"approval_id,omitempty"`
	DependsOn      []jobDepEdge   `json:"depends_on,omitempty"`
	TriggerContext map[string]any `json:"trigger_context,omitempty"`
}

type approvalRecordLite struct {
	ID         string `json:"id"`
	TenantID   string `json:"tenant_id,omitempty"`
	Action     string `json:"action"`
	ResourceID string `json:"resource_id"`
	Status     string `json:"status"`
	Revision   int64  `json:"revision"`
}

func approvalMatchesJobTenant(approvalTenantID, jobTenantID string) bool {
	approvalTenantID = strings.TrimSpace(approvalTenantID)
	jobTenantID = strings.TrimSpace(jobTenantID)
	return approvalTenantID == "" || jobTenantID == "" || approvalTenantID == jobTenantID
}

type approvalListPageLite struct {
	Items      []approvalRecordLite `json:"items"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

type jobRecordLite struct {
	ID        string       `json:"id"`
	TenantID  string       `json:"tenant_id"`
	State     string       `json:"state"`
	DependsOn []jobDepEdge `json:"depends_on"`
}

type jobListPageLite struct {
	Items      []jobRecordLite `json:"items"`
	NextCursor string          `json:"next_cursor"`
}

func fetchApprovalGateJob(ctx context.Context, do RequestFunc, escapedJobID string) (approvalGateJobRecord, error) {
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/jobs/" + escapedJobID,
	})
	if err != nil {
		return approvalGateJobRecord{}, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return approvalGateJobRecord{}, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body, ETag: resp.Headers.Get("ETag")}
	}
	var job approvalGateJobRecord
	if err := json.Unmarshal(resp.Body, &job); err != nil {
		return approvalGateJobRecord{}, err
	}
	return job, nil
}

func fetchPendingApprovalPage(ctx context.Context, do RequestFunc, tenantID, cursor string) (approvalListPageLite, error) {
	q := url.Values{}
	q.Set("status", "pending")
	if tenantID != "" {
		q.Set("tenant_id", tenantID)
	}
	q.Set("limit", strconv.Itoa(mcpPendingApprovalScanPageLimit))
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/control/approvals", q),
	})
	if err != nil {
		return approvalListPageLite{}, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return approvalListPageLite{}, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body, ETag: resp.Headers.Get("ETag")}
	}
	var page approvalListPageLite
	if err := json.Unmarshal(resp.Body, &page); err != nil {
		return approvalListPageLite{}, err
	}
	return page, nil
}

func findMatchingApprovalID(items []approvalRecordLite, job approvalGateJobRecord) (string, bool) {
	for _, item := range items {
		if item.Action == "job:approval_gate" && item.ResourceID == job.ID && approvalMatchesJobTenant(item.TenantID, job.TenantID) {
			return item.ID, true
		}
	}
	return "", false
}

func resolveApprovalIDForJob(ctx context.Context, do RequestFunc, job approvalGateJobRecord) (string, bool, error) {
	if job.ApprovalID != nil && strings.TrimSpace(*job.ApprovalID) != "" {
		return strings.TrimSpace(*job.ApprovalID), false, nil
	}
	cursor := ""
	seen := map[string]bool{}
	for range maxMCPPendingApprovalScanPages {
		page, err := fetchPendingApprovalPage(ctx, do, job.TenantID, cursor)
		if err != nil {
			return "", false, err
		}
		if approvalID, ok := findMatchingApprovalID(page.Items, job); ok {
			return approvalID, false, nil
		}
		if page.NextCursor == "" || page.NextCursor == cursor || seen[page.NextCursor] {
			return "", false, nil
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return "", true, nil
}

func fetchApprovalDetails(ctx context.Context, do RequestFunc, approvalID string) (map[string]any, string, error) {
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/approvals/" + url.PathEscape(approvalID),
	})
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, "", &backendHTTPError{Status: resp.StatusCode, Body: resp.Body, ETag: resp.Headers.Get("ETag")}
	}
	var obj map[string]any
	if err := json.Unmarshal(resp.Body, &obj); err != nil {
		return nil, "", err
	}
	etag := strings.TrimSpace(resp.Headers.Get("ETag"))
	if etag == "" {
		if rev, ok := obj["revision"].(float64); ok && rev >= 1 {
			etag = fmt.Sprintf(`"rev-%d"`, int64(rev))
		}
	}
	return obj, etag, nil
}

func resolveUpstreamStatesWithWarnings(ctx context.Context, do RequestFunc, deps []jobDepEdge) ([]jobDepEdge, []string) {
	out := make([]jobDepEdge, 0, len(deps))
	var warnings []string
	for _, dep := range deps {
		edge := dep
		resp, err := do(ctx, APIRequest{
			Plane:  PlaneControl,
			Method: http.MethodGet,
			Path:   "/v1/control/jobs/" + url.PathEscape(dep.JobID),
		})
		switch {
		case err != nil:
			edge.State = "unknown"
			warnings = append(warnings, fmt.Sprintf("unable to load upstream job %s: %v", dep.JobID, err))
		case resp.StatusCode == http.StatusNotFound:
			edge.State = "missing"
		case resp.StatusCode >= http.StatusBadRequest:
			edge.State = "unknown"
			warnings = append(warnings, fmt.Sprintf("unable to load upstream job %s: HTTP %d", dep.JobID, resp.StatusCode))
		default:
			var up jobRecordLite
			if json.Unmarshal(resp.Body, &up) == nil {
				edge.State = up.State
			}
		}
		out = append(out, edge)
	}
	return out, warnings
}

func resolveBoundedDownstreamJobs(ctx context.Context, do RequestFunc, targetID, tenantID string) ([]jobDepEdge, bool, error) {
	downstream := make([]jobDepEdge, 0)
	cursor := ""
	seen := map[string]bool{}
	for range maxMCPApprovalGateDownstreamPages {
		query := url.Values{}
		if tenantID != "" {
			query.Set("tenant_id", tenantID)
		}
		query.Set("limit", strconv.Itoa(mcpApprovalGateDownstreamPageLimit))
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		resp, err := do(ctx, APIRequest{
			Plane:  PlaneControl,
			Method: http.MethodGet,
			Path:   buildPathWithQuery("/v1/control/jobs", query),
		})
		if err != nil {
			return nil, false, err
		}
		if resp.StatusCode >= http.StatusBadRequest {
			return nil, false, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body}
		}
		var page jobListPageLite
		if err := json.Unmarshal(resp.Body, &page); err != nil {
			return nil, false, err
		}
		for _, item := range page.Items {
			for _, dep := range item.DependsOn {
				if dep.JobID == targetID {
					downstream = append(downstream, jobDepEdge{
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

func handleInspectApprovalGate(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	escapedID, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	job, err := fetchApprovalGateJob(ctx, do, escapedID)
	if err != nil {
		return nil, err
	}
	var warnings []string
	approvalID, scanTruncated, err := resolveApprovalIDForJob(ctx, do, job)
	if err != nil {
		warnings = append(warnings, fmt.Sprintf("unable to resolve linked approval: %v", err))
	} else if scanTruncated {
		warnings = append(warnings, fmt.Sprintf("pending approval fallback scan reached the %d-page bound without finding a match", maxMCPPendingApprovalScanPages))
	}

	var (
		approvalObj  map[string]any
		approvalETag string
	)
	if approvalID != "" {
		approvalObj, approvalETag, err = fetchApprovalDetails(ctx, do, approvalID)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("unable to load approval %s: %v", approvalID, err))
		}
	}

	upstream, upWarnings := resolveUpstreamStatesWithWarnings(ctx, do, job.DependsOn)
	warnings = append(warnings, upWarnings...)

	downstream, downstreamTruncated, downErr := resolveBoundedDownstreamJobs(ctx, do, job.ID, job.TenantID)
	if downErr != nil {
		downstream = []jobDepEdge{}
		warnings = append(warnings, fmt.Sprintf("unable to load downstream dependent jobs: %v", downErr))
	} else if downstreamTruncated {
		warnings = append(warnings, fmt.Sprintf("downstream job scan reached the %d-page bound; additional waiting jobs may exist", maxMCPApprovalGateDownstreamPages))
	}

	out := map[string]any{
		"job_id":               job.ID,
		"tenant_id":            job.TenantID,
		"kind":                 job.Kind,
		"state":                job.State,
		"approval_id":          approvalID,
		"etag":                 approvalETag,
		"upstream":             upstream,
		"downstream":           downstream,
		"downstream_truncated": downstreamTruncated,
	}
	if job.TriggerContext != nil {
		out["trigger_context"] = job.TriggerContext
	}
	if approvalObj != nil {
		out["approval"] = approvalObj
	}
	if len(warnings) > 0 {
		out["warnings"] = warnings
	}
	return out, nil
}

func handleDecideJobApprovalGate(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	escapedJobID, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	decision, err := reqStringArg(args, "decision")
	if err != nil {
		return nil, err
	}
	if decision != "approve" && decision != "reject" {
		return nil, &invalidParamsError{msg: fmt.Sprintf("decision must be approve or reject, got %q", decision)}
	}
	if _, err := reqStringArg(args, "if_match"); err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}

	job, err := fetchApprovalGateJob(ctx, do, escapedJobID)
	if err != nil {
		return nil, err
	}
	approvalID, scanTruncated, err := resolveApprovalIDForJob(ctx, do, job)
	if err != nil {
		return nil, err
	}
	if approvalID == "" {
		msg := fmt.Sprintf("no pending approval found for job %s", job.ID)
		if scanTruncated {
			msg = fmt.Sprintf("no pending approval found for job %s within %d pages", job.ID, maxMCPPendingApprovalScanPages)
		}
		return nil, &invalidParamsError{msg: msg}
	}

	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery("/v1/control/approvals/"+url.PathEscape(approvalID)+"/"+decision, query),
		Headers: hdr,
	})
}
