package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type jobDepEdgeView struct {
	JobID        string `json:"job_id"`
	State        string `json:"state"`
	AllowFailure bool   `json:"allow_failure"`
	Status       string `json:"status,omitempty"`
}

type jobDepsReport struct {
	JobID      string           `json:"job_id"`
	State      string           `json:"state"`
	Upstream   []jobDepEdgeView `json:"upstream"`
	Downstream []jobDepEdgeView `json:"downstream"`
}

type cliJobRecord struct {
	ID        string                 `json:"id"`
	TenantID  string                 `json:"tenant_id"`
	State     string                 `json:"state"`
	DependsOn []domain.JobDependency `json:"depends_on,omitempty"`
}

type cliJobListPage struct {
	Items      []cliJobRecord `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

func parseDependsOnFlag(raw string) (domain.JobDependency, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return domain.JobDependency{}, fmt.Errorf("invalid --depends-on %q: empty value", raw)
	}
	id, suffix, hasSuffix := strings.Cut(trimmed, ":")
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return domain.JobDependency{}, fmt.Errorf("invalid --depends-on %q: %w", raw, err)
	}
	allowFailure := false
	if hasSuffix {
		switch strings.TrimSpace(suffix) {
		case "allow_failure", "true":
			allowFailure = true
		case "false":
			allowFailure = false
		default:
			return domain.JobDependency{}, fmt.Errorf("invalid --depends-on %q: unknown modifier %q (want allow_failure, true, or false)", raw, suffix)
		}
	}
	return domain.JobDependency{JobID: id, AllowFailure: allowFailure}, nil
}

func mergeDependsOnFlags(existing []domain.JobDependency, rawFlags []string) ([]domain.JobDependency, error) {
	var out []domain.JobDependency
	seen := make(map[string]struct{})
	for _, dep := range existing {
		if err := domain.ValidateEntityID(domain.KindJob, dep.JobID); err != nil {
			return nil, fmt.Errorf("invalid depends_on job %q: %w", dep.JobID, err)
		}
		if _, dup := seen[dep.JobID]; dup {
			return nil, fmt.Errorf("duplicate depends_on job %q", dep.JobID)
		}
		seen[dep.JobID] = struct{}{}
		out = append(out, dep)
	}
	for _, raw := range rawFlags {
		dep, err := parseDependsOnFlag(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[dep.JobID]; dup {
			return nil, fmt.Errorf("duplicate --depends-on job %q", dep.JobID)
		}
		seen[dep.JobID] = struct{}{}
		out = append(out, dep)
	}
	if len(out) > domain.MaxJobDependencies {
		return nil, fmt.Errorf("too many --depends-on entries (%d, max %d)", len(out), domain.MaxJobDependencies)
	}
	return out, nil
}

func jobCreateCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job create", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.StringP("file", "f", "", "path to JobAdmission JSON file ('-' for stdin)")
	tenantID := fs.String("tenant-id", "", "tenant identifier")
	poolID := fs.String("pool-id", "", "target pool id (polp_...)")
	sourceID := fs.String("source-id", "", "source id (src_...)")
	profileID := fs.String("profile-id", "", "execution profile id (prf_...)")
	priority := fs.Int64("priority", 0, "job scheduling priority")
	trustTier := fs.String("trust-tier", "standard", "job trust tier")
	handoffMode := fs.String("handoff-mode", "jit_ephemeral", "handoff mode (jit_ephemeral|external-ci|http-burst|cd)")
	estimatedUnits := fs.Int64("estimated-units", 1, "estimated execution units")
	budgetID := fs.String("budget-id", "", "optional budget id (bud_...)")
	dependsOn := fs.StringArray("depends-on", nil, "upstream dependency <job_id>[:allow_failure] (repeatable)")
	idemKey := fs.String("idempotency-key", "", "Idempotency-Key header value (default: generated)")
	expectedMode := fs.String("expected-dispatch-mode", "", "optional rollout-mode guard (shadow|canary|live)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting the job")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("job create takes no positional arguments, got %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	key, err := resolveIdempotencyKey("create", "", *dryRun, *idemKey, fs.Changed("idempotency-key"))
	if err != nil {
		return err
	}
	payload, effectiveKey, generatedKey, err := buildJobCreatePayload(fs, stdin, *file, jobCreateFlags{
		tenantID:       *tenantID,
		poolID:         *poolID,
		sourceID:       *sourceID,
		profileID:      *profileID,
		priority:       *priority,
		trustTier:      *trustTier,
		handoffMode:    *handoffMode,
		estimatedUnits: *estimatedUnits,
		budgetID:       *budgetID,
		idempotencyKey: key,
		dependsOn:      *dependsOn,
	})
	if err != nil {
		return err
	}
	var modePtr *string
	if fs.Changed("expected-dispatch-mode") {
		modePtr = expectedMode
	}
	rawurl, err := buildJobActionURL(ep, "/v1/control/jobs", *dryRun, modePtr)
	if err != nil {
		return err
	}
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("Idempotency-Key", effectiveKey)
	res, err := apiDo(ctx, http.MethodPost, rawurl, payload, hdr, *dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, effectiveKey, generatedKey, *dryRun)
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return withGeneratedKeyHint(err, effectiveKey, generatedKey, *dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, "/v1/control/jobs", res, body), effectiveKey, generatedKey, *dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), effectiveKey, generatedKey, *dryRun)
}

type jobCreateFlags struct {
	tenantID       string
	poolID         string
	sourceID       string
	profileID      string
	priority       int64
	trustTier      string
	handoffMode    string
	estimatedUnits int64
	budgetID       string
	idempotencyKey string
	dependsOn      []string
}

var jobCreateInlineFlags = []string{
	"tenant-id",
	"pool-id",
	"source-id",
	"profile-id",
	"priority",
	"trust-tier",
	"handoff-mode",
	"estimated-units",
	"budget-id",
}

func validateJobCreateFileFlags(fs *pflag.FlagSet) error {
	var conflicting []string
	for _, name := range jobCreateInlineFlags {
		if fs.Changed(name) {
			conflicting = append(conflicting, "--"+name)
		}
	}
	if len(conflicting) > 0 {
		return fmt.Errorf("cannot combine --file with inline flags: %s", strings.Join(conflicting, ", "))
	}
	return nil
}

func resolveJobCreateIdempotencyKey(fs *pflag.FlagSet, doc map[string]any, filePath, fallbackKey string) (string, bool, error) {
	if fs.Changed("idempotency-key") {
		doc["idempotency_key"] = fallbackKey
		return fallbackKey, false, nil
	}
	if rawKey, ok := doc["idempotency_key"].(string); ok {
		if trimmed := strings.TrimSpace(rawKey); trimmed != "" {
			if len(trimmed) > 256 || strings.ContainsAny(trimmed, "\r\n") {
				return "", false, fmt.Errorf("invalid idempotency_key in %s", filePath)
			}
			doc["idempotency_key"] = trimmed
			return trimmed, false, nil
		}
	}
	doc["idempotency_key"] = fallbackKey
	return fallbackKey, true, nil
}

func loadJobCreateDoc(fs *pflag.FlagSet, stdin io.Reader, filePath string, f jobCreateFlags) (map[string]any, error) {
	if filePath != "" {
		if err := validateJobCreateFileFlags(fs); err != nil {
			return nil, err
		}
		raw, err := readInput(filePath, stdin)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", filePath, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("parse %s: %w", filePath, err)
		}
		if doc == nil {
			return nil, fmt.Errorf("parse %s: expected a JSON object", filePath)
		}
		return doc, nil
	}
	doc := map[string]any{
		"tenant_id":       f.tenantID,
		"pool_id":         f.poolID,
		"source_id":       f.sourceID,
		"profile_id":      f.profileID,
		"priority":        f.priority,
		"trust_tier":      f.trustTier,
		"handoff_mode":    f.handoffMode,
		"estimated_units": f.estimatedUnits,
	}
	if f.budgetID != "" {
		doc["budget_id"] = f.budgetID
	}
	return doc, nil
}

func buildJobCreatePayload(fs *pflag.FlagSet, stdin io.Reader, filePath string, f jobCreateFlags) ([]byte, string, bool, error) {
	doc, err := loadJobCreateDoc(fs, stdin, filePath, f)
	if err != nil {
		return nil, "", false, err
	}
	effectiveKey, generatedKey, err := resolveJobCreateIdempotencyKey(fs, doc, filePath, f.idempotencyKey)
	if err != nil {
		return nil, "", false, err
	}
	var existingDeps []domain.JobDependency
	if rawDeps, ok := doc["depends_on"]; ok && rawDeps != nil {
		encoded, err := json.Marshal(rawDeps)
		if err != nil {
			return nil, "", false, fmt.Errorf("encode existing depends_on: %w", err)
		}
		if err := json.Unmarshal(encoded, &existingDeps); err != nil {
			return nil, "", false, fmt.Errorf("decode existing depends_on: %w", err)
		}
	}
	if len(existingDeps) > 0 || len(f.dependsOn) > 0 {
		merged, err := mergeDependsOnFlags(existingDeps, f.dependsOn)
		if err != nil {
			return nil, "", false, err
		}
		doc["depends_on"] = merged
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return nil, "", false, err
	}
	return encoded, effectiveKey, generatedKey, nil
}

func classifyUpstreamEdgeStatus(state string, allowFailure bool) string {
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

func fetchCLIJob(ctx context.Context, ep, jobID string) (cliJobRecord, bool, error) {
	path := "/v1/control/jobs/" + jobID
	res, err := apiDo(ctx, http.MethodGet, ep+path, nil, nil, false)
	if err != nil {
		return cliJobRecord{}, false, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return cliJobRecord{}, false, err
	}
	if res.StatusCode == http.StatusNotFound {
		return cliJobRecord{}, false, nil
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return cliJobRecord{}, false, responseError(http.MethodGet, path, res, body)
	}
	var rec cliJobRecord
	if err := json.Unmarshal(body, &rec); err != nil {
		return cliJobRecord{}, false, fmt.Errorf("decode job %s: %w", jobID, err)
	}
	return rec, true, nil
}

func fetchDownstreamDependents(ctx context.Context, ep, tenantID, targetJobID string) ([]jobDepEdgeView, error) {
	var downstream []jobDepEdgeView
	cursor := ""
	for {
		q := url.Values{}
		if tenantID != "" {
			q.Set("tenant_id", tenantID)
		}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		path := "/v1/control/jobs"
		if encoded := q.Encode(); encoded != "" {
			path += "?" + encoded
		}
		res, err := apiDo(ctx, http.MethodGet, ep+path, nil, nil, false)
		if err != nil {
			return nil, err
		}
		body, err := readBody(res)
		_ = res.Body.Close()
		if err != nil {
			return nil, err
		}
		if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
			return nil, responseError(http.MethodGet, "/v1/control/jobs", res, body)
		}
		var page cliJobListPage
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode jobs list: %w", err)
		}
		for _, item := range page.Items {
			for _, dep := range item.DependsOn {
				if dep.JobID == targetJobID {
					downstream = append(downstream, jobDepEdgeView{
						JobID:        item.ID,
						State:        item.State,
						AllowFailure: dep.AllowFailure,
					})
					break
				}
			}
		}
		if page.NextCursor == "" || page.NextCursor == cursor {
			break
		}
		cursor = page.NextCursor
	}
	return downstream, nil
}

func jobDepsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job deps", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	asJSON := fs.Bool("json", false, "emit dependency report as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job deps requires exactly one job id")
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	target, found, err := fetchCLIJob(ctx, ep, jobID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("job %s not found", jobID)
	}
	upstream := make([]jobDepEdgeView, 0, len(target.DependsOn))
	for _, dep := range target.DependsOn {
		up, ok, err := fetchCLIJob(ctx, ep, dep.JobID)
		if err != nil {
			return err
		}
		state := "missing"
		if ok {
			state = up.State
		}
		upstream = append(upstream, jobDepEdgeView{
			JobID:        dep.JobID,
			State:        state,
			AllowFailure: dep.AllowFailure,
			Status:       classifyUpstreamEdgeStatus(state, dep.AllowFailure),
		})
	}
	downstream, err := fetchDownstreamDependents(ctx, ep, target.TenantID, target.ID)
	if err != nil {
		return err
	}
	if downstream == nil {
		downstream = []jobDepEdgeView{}
	}
	report := jobDepsReport{
		JobID:      target.ID,
		State:      target.State,
		Upstream:   upstream,
		Downstream: downstream,
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	return writeJobDepsTable(stdout, report)
}

func writeJobDepsTable(w io.Writer, report jobDepsReport) error {
	if _, err := fmt.Fprintf(w, "Job: %s (state: %s)\n", report.JobID, report.State); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Upstream dependencies (%d):\n", len(report.Upstream)); err != nil {
		return err
	}
	if len(report.Upstream) == 0 {
		if _, err := fmt.Fprintln(w, "  (none)"); err != nil {
			return err
		}
	}
	for _, up := range report.Upstream {
		if _, err := fmt.Fprintf(w, "  - %s  state=%s  allow_failure=%t  status=%s\n", up.JobID, up.State, up.AllowFailure, up.Status); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "Downstream dependents (%d):\n", len(report.Downstream)); err != nil {
		return err
	}
	if len(report.Downstream) == 0 {
		if _, err := fmt.Fprintln(w, "  (none)"); err != nil {
			return err
		}
	}
	for _, down := range report.Downstream {
		if _, err := fmt.Fprintf(w, "  - %s  state=%s  allow_failure=%t\n", down.JobID, down.State, down.AllowFailure); err != nil {
			return err
		}
	}
	return nil
}
