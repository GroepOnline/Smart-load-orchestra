package ilb

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/pflag"
)

const maxResponseBytes = 8 << 20

var ifMatchRevision = regexp.MustCompile(`^[0-9]+$`)

// PolicyStatus mirrors the /v1/control/policy/ilb JSON response without pulling
// server-side control/storage packages into edge binaries.
type PolicyStatus struct {
	PolicyRevision     int64               `json:"policy_revision"`
	ActiveRevision     int64               `json:"active_revision"`
	ActiveDigest       string              `json:"active_digest"`
	ActivePolicy       json.RawMessage     `json:"active_policy,omitempty"`
	PromotedAt         *time.Time          `json:"promoted_at,omitempty"`
	HasPrevious        bool                `json:"has_previous"`
	PreviousDigest     string              `json:"previous_digest,omitempty"`
	HasShadow          bool                `json:"has_shadow"`
	ShadowRevision     int64               `json:"shadow_revision,omitempty"`
	ShadowDigest       string              `json:"shadow_digest,omitempty"`
	ShadowStats        *ShadowStats        `json:"shadow_stats,omitempty"`
	CanaryWeightPct    int                 `json:"canary_weight_pct"`
	CanaryStats        *CanaryStats        `json:"canary_stats,omitempty"`
	ActiveStats        *CanaryStats        `json:"active_stats,omitempty"`
	SLOGuardrails      SLOGuardrails       `json:"slo_guardrails"`
	LastRollbackReason string              `json:"last_rollback_reason,omitempty"`
	LastRollbackAt     *time.Time          `json:"last_rollback_at,omitempty"`
	SyncStatus         SyncStatus          `json:"sync_status"`
	AutoresearchStatus *AutoresearchStatus `json:"autoresearch_status,omitempty"`
}

// ShadowStats mirrors ILBShadowStats from the control plane contract.
type ShadowStats struct {
	Observations          int64     `json:"observations"`
	Divergences           int64     `json:"divergences"`
	Errors                int64     `json:"errors"`
	Panics                int64     `json:"panics"`
	SafetyViolations      int64     `json:"safety_violations"`
	StagedAt              time.Time `json:"staged_at"`
	MinObservations       int64     `json:"min_observations"`
	MinObservationWindowS int64     `json:"min_observation_window_sec"`
	ReadyToPromote        bool      `json:"ready_to_promote"`
}

// CanaryStats mirrors ILBCanaryStats from the control plane contract.
type CanaryStats struct {
	Observations     int64     `json:"observations"`
	Errors           int64     `json:"errors"`
	Panics           int64     `json:"panics"`
	Failovers        int64     `json:"failovers"`
	PSIBreaches      int64     `json:"psi_breaches"`
	SafetyViolations int64     `json:"safety_violations"`
	ErrorRatePct     float64   `json:"error_rate_pct"`
	FailoverRatePct  float64   `json:"failover_rate_pct"`
	StartedAt        time.Time `json:"started_at"`
}

// SLOGuardrails mirrors ILBSLOGuardrails from the control plane contract.
type SLOGuardrails struct {
	Enabled            bool    `json:"enabled"`
	MaxErrorRatePct    float64 `json:"max_error_rate_pct,omitempty"`
	MaxFailoverRatePct float64 `json:"max_failover_rate_pct,omitempty"`
	MaxErrors          int64   `json:"max_errors,omitempty"`
	MaxPSIBreaches     int64   `json:"max_psi_breaches,omitempty"`
	MinSamples         int64   `json:"min_samples,omitempty"`
	SoakWindowSec      int64   `json:"soak_window_sec,omitempty"`
}

// SyncStatus mirrors ILBSyncStatus from the control plane contract.
type SyncStatus struct {
	StateRevision   int64      `json:"state_revision"`
	LastSyncedAt    *time.Time `json:"last_synced_at,omitempty"`
	SyncSource      string     `json:"sync_source,omitempty"`
	PubSubConnected bool       `json:"pubsub_connected"`
}

// StageShadowRequest mirrors StageShadowILBPolicyRequest.
type StageShadowRequest struct {
	Policy                json.RawMessage `json:"policy"`
	MinObservations       int64           `json:"min_observations,omitempty"`
	MinObservationWindowS int64           `json:"min_observation_window_sec,omitempty"`
}

// ConfigureCanaryRequest mirrors ConfigureILBCanaryRequest.
type ConfigureCanaryRequest struct {
	CanaryWeightPct int            `json:"canary_weight_pct"`
	SLOGuardrails   *SLOGuardrails `json:"slo_guardrails,omitempty"`
}

// UpdateSLOGuardrailsRequest mirrors UpdateILBSLOGuardrailsRequest.
type UpdateSLOGuardrailsRequest struct {
	SLOGuardrails SLOGuardrails `json:"slo_guardrails"`
}

// PromoteShadowRequest mirrors PromoteShadowILBPolicyRequest.
type PromoteShadowRequest struct {
	MinObservations       int64 `json:"min_observations,omitempty"`
	MinObservationWindowS int64 `json:"min_observation_window_sec,omitempty"`
}

func extractCommandAction(args []string, takesValue, isAction func(string) bool) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && takesValue(arg) {
				i++
			}
			continue
		}
		if !isAction(arg) {
			return "", nil, false
		}
		remaining := make([]string, 0, len(args)-1)
		remaining = append(remaining, args[:i]...)
		remaining = append(remaining, args[i+1:]...)
		return arg, remaining, true
	}
	return "", nil, false
}

func hasCommandHelpArg(args []string, takesValue func(string) bool) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
		if strings.HasPrefix(arg, "-") && !strings.Contains(arg, "=") && takesValue(arg) {
			i++
		}
	}
	return false
}

func normalizeIfMatch(value string) (string, error) {
	v := strings.Trim(strings.TrimSpace(value), `"`)
	v = strings.TrimPrefix(v, "rev-")
	if !ifMatchRevision.MatchString(v) {
		return "", fmt.Errorf("invalid --if-match %q: want rev-<n>", value)
	}
	return `"rev-` + v + `"`, nil
}

func readInput(path string, stdin io.Reader) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(stdin)
	}
	return os.ReadFile(path) //nolint:gosec // CLI reads operator-specified file path
}

func readBoundedBody(res *http.Response) ([]byte, error) {
	limited := io.LimitReader(res.Body, maxResponseBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if len(data) > maxResponseBytes {
		return nil, fmt.Errorf("response exceeds %d bytes", maxResponseBytes)
	}
	return data, nil
}

func formatHTTPError(method, path string, res *http.Response, body []byte) error {
	msg := fmt.Sprintf("%s %s failed: %s", method, path, res.Status)
	if snippet := strings.TrimSpace(string(body)); snippet != "" {
		if len(snippet) > 512 {
			snippet = snippet[:512] + "..."
		}
		msg += ": " + snippet
	}
	if res.StatusCode == http.StatusPreconditionFailed {
		msg += " (policy revision changed concurrently; run `chef-cli ilb status` and retry)"
	}
	return errors.New(msg)
}

func (r runner) fetchCurrentStatus(ctx context.Context, ep string) (PolicyStatus, string, []byte, error) {
	res, err := r.apiDo(ctx, http.MethodGet, ep+PolicyStatusPath, nil, nil, false)
	if err != nil {
		return PolicyStatus{}, "", nil, err
	}
	body, err := readBoundedBody(res)
	_ = res.Body.Close()
	if err != nil {
		return PolicyStatus{}, "", nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return PolicyStatus{}, "", nil, formatHTTPError(http.MethodGet, PolicyStatusPath, res, body)
	}
	var status PolicyStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return PolicyStatus{}, "", nil, fmt.Errorf("decode ILB policy status: %w", err)
	}
	etag := strings.TrimSpace(res.Header.Get("ETag"))
	if etag == "" && status.PolicyRevision > 0 {
		etag = fmt.Sprintf(`"rev-%d"`, status.PolicyRevision)
	}
	return status, etag, body, nil
}

func (r runner) resolveIfMatch(ctx context.Context, ep, explicit string, hasExplicit bool) (string, error) {
	if hasExplicit {
		return normalizeIfMatch(explicit)
	}
	_, etag, _, err := r.fetchCurrentStatus(ctx, ep)
	if err != nil {
		return "", fmt.Errorf("auto-fetch current ILB policy ETag: %w", err)
	}
	return normalizeIfMatch(etag)
}

func (r runner) doMutation(ctx context.Context, ep, method, path string, payload []byte, etag string, dryRun bool) ([]byte, error) {
	rawurl := ep + path
	if dryRun {
		rawurl += "?dry_run=true"
	}
	hdr := http.Header{"If-Match": {etag}}
	res, err := r.apiDo(ctx, method, rawurl, payload, hdr, dryRun)
	if err != nil {
		return nil, err
	}
	body, err := readBoundedBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, formatHTTPError(method, path, res, body)
	}
	return body, nil
}

func confirmILBAction(stdin io.Reader, stderr io.Writer, action, etag string) error {
	if _, err := fmt.Fprintf(stderr, "Confirm ILB %s against %s? [y/N]: ", action, etag); err != nil {
		return err
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("ilb %s aborted by operator", action)
	}
	return nil
}

func decodeILBShadowRequest(raw []byte, fs *pflag.FlagSet, minObs, minWin int64) (StageShadowRequest, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return StageShadowRequest{}, fmt.Errorf("parse shadow policy JSON: %w", err)
	}
	var req StageShadowRequest
	if _, hasPolicy := envelope["policy"]; hasPolicy {
		if err := json.Unmarshal(raw, &req); err != nil {
			return StageShadowRequest{}, fmt.Errorf("parse stage shadow request: %w", err)
		}
	} else {
		req.Policy = json.RawMessage(raw)
	}
	if fs.Changed("min-observations") {
		if minObs < 0 {
			return StageShadowRequest{}, fmt.Errorf("--min-observations must be >= 0")
		}
		req.MinObservations = minObs
	}
	if fs.Changed("min-window-sec") {
		if minWin < 0 {
			return StageShadowRequest{}, fmt.Errorf("--min-window-sec must be >= 0")
		}
		req.MinObservationWindowS = minWin
	}
	return req, nil
}

func readGuardrailsFile(path string, stdin io.Reader) (SLOGuardrails, error) {
	raw, err := readInput(path, stdin)
	if err != nil {
		return SLOGuardrails{}, fmt.Errorf("read %s: %w", path, err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return SLOGuardrails{}, fmt.Errorf("parse guardrails JSON: %w", err)
	}
	if inner, ok := envelope["slo_guardrails"]; ok {
		var g SLOGuardrails
		if err := json.Unmarshal(inner, &g); err != nil {
			return SLOGuardrails{}, fmt.Errorf("parse slo_guardrails: %w", err)
		}
		return g, nil
	}
	var g SLOGuardrails
	if err := json.Unmarshal(raw, &g); err != nil {
		return SLOGuardrails{}, fmt.Errorf("parse ILBSLOGuardrails: %w", err)
	}
	return g, nil
}

func applyGuardrailFlags(fs *pflag.FlagSet, g *SLOGuardrails, enabled bool, maxErrRate, maxFailRate float64, maxErrors, maxPSI, minSamples, soakSec int64) {
	if fs.Changed("enabled") {
		g.Enabled = enabled
	}
	if fs.Changed("max-error-rate-pct") {
		g.MaxErrorRatePct = maxErrRate
	}
	if fs.Changed("max-failover-rate-pct") {
		g.MaxFailoverRatePct = maxFailRate
	}
	if fs.Changed("max-errors") {
		g.MaxErrors = maxErrors
	}
	if fs.Changed("max-psi-breaches") {
		g.MaxPSIBreaches = maxPSI
	}
	if fs.Changed("min-samples") {
		g.MinSamples = minSamples
	}
	if fs.Changed("soak-window-sec") {
		g.SoakWindowSec = soakSec
	}
}

func encodeILBPromotePayload(fs *pflag.FlagSet, minObs, minWin int64) ([]byte, error) {
	if !fs.Changed("min-observations") && !fs.Changed("min-window-sec") {
		return nil, nil
	}
	if minObs < 0 || minWin < 0 {
		return nil, fmt.Errorf("--min-observations and --min-window-sec must be >= 0")
	}
	return json.Marshal(PromoteShadowRequest{
		MinObservations:       minObs,
		MinObservationWindowS: minWin,
	})
}

func writeILBOutput(w io.Writer, body []byte, asTable bool) error {
	if !asTable {
		if _, err := w.Write(body); err != nil {
			return err
		}
		if len(body) > 0 && body[len(body)-1] != '\n' {
			_, err := w.Write([]byte{'\n'})
			return err
		}
		return nil
	}
	var status PolicyStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return fmt.Errorf("decode ILB policy status: %w", err)
	}
	return writeILBStatusTable(w, status)
}

func shortDigest(d string) string {
	if d == "" {
		return "-"
	}
	if len(d) > 12 {
		return d[:12]
	}
	return d
}

func writeILBStatusTable(w io.Writer, st PolicyStatus) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintf(tw, "FIELD\tVALUE\n"); err != nil {
		return err
	}
	rows := [][2]string{
		{"policy_revision", fmt.Sprintf("rev-%d", st.PolicyRevision)},
		{"active_revision", fmt.Sprintf("rev-%d", st.ActiveRevision)},
		{"active_digest", shortDigest(st.ActiveDigest)},
		{"has_previous", fmt.Sprintf("%t", st.HasPrevious)},
		{"has_shadow", fmt.Sprintf("%t", st.HasShadow)},
		{"canary_weight_pct", fmt.Sprintf("%d%%", st.CanaryWeightPct)},
		{"slo_guardrails_enabled", fmt.Sprintf("%t", st.SLOGuardrails.Enabled)},
		{"sync_state_revision", fmt.Sprintf("%d", st.SyncStatus.StateRevision)},
		{"sync_pubsub_connected", fmt.Sprintf("%t", st.SyncStatus.PubSubConnected)},
	}
	if st.SyncStatus.SyncSource != "" {
		rows = append(rows, [2]string{"sync_source", st.SyncStatus.SyncSource})
	}
	if st.HasShadow {
		rows = append(rows,
			[2]string{"shadow_revision", fmt.Sprintf("rev-%d", st.ShadowRevision)},
			[2]string{"shadow_digest", shortDigest(st.ShadowDigest)},
		)
	}
	if st.ShadowStats != nil {
		rows = append(rows,
			[2]string{"ready_to_promote", fmt.Sprintf("%t", st.ShadowStats.ReadyToPromote)},
			[2]string{"shadow_observations", fmt.Sprintf("%d/%d", st.ShadowStats.Observations, st.ShadowStats.MinObservations)},
			[2]string{"shadow_divergences", fmt.Sprintf("%d", st.ShadowStats.Divergences)},
			[2]string{"shadow_errors", fmt.Sprintf("%d", st.ShadowStats.Errors)},
			[2]string{"shadow_safety_violations", fmt.Sprintf("%d", st.ShadowStats.SafetyViolations)},
		)
	}
	if st.CanaryStats != nil {
		rows = append(rows,
			[2]string{"canary_observations", fmt.Sprintf("%d", st.CanaryStats.Observations)},
			[2]string{"canary_error_rate_pct", fmt.Sprintf("%.2f%%", st.CanaryStats.ErrorRatePct)},
			[2]string{"canary_failover_rate_pct", fmt.Sprintf("%.2f%%", st.CanaryStats.FailoverRatePct)},
			[2]string{"canary_safety_violations", fmt.Sprintf("%d", st.CanaryStats.SafetyViolations)},
		)
	}
	if st.ActiveStats != nil {
		rows = append(rows,
			[2]string{"active_observations", fmt.Sprintf("%d", st.ActiveStats.Observations)},
			[2]string{"active_error_rate_pct", fmt.Sprintf("%.2f%%", st.ActiveStats.ErrorRatePct)},
		)
	}
	if st.LastRollbackReason != "" {
		rows = append(rows, [2]string{"last_rollback_reason", st.LastRollbackReason})
	}
	rows = appendAutoresearchStatusRows(rows, st.AutoresearchStatus)
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", row[0], row[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}
