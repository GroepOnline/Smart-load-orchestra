package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func fetchCurrentILBStatus(ctx context.Context, ep string) (controlsvc.ILBPolicyStatus, string, []byte, error) {
	res, err := apiDo(ctx, http.MethodGet, ep+ilbPolicyStatusPath, nil, nil, false)
	if err != nil {
		return controlsvc.ILBPolicyStatus{}, "", nil, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return controlsvc.ILBPolicyStatus{}, "", nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return controlsvc.ILBPolicyStatus{}, "", nil, responseError(http.MethodGet, ilbPolicyStatusPath, res, body)
	}
	var status controlsvc.ILBPolicyStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return controlsvc.ILBPolicyStatus{}, "", nil, fmt.Errorf("decode ILB policy status: %w", err)
	}
	etag := strings.TrimSpace(res.Header.Get("ETag"))
	if etag == "" && status.PolicyRevision > 0 {
		etag = fmt.Sprintf(`"rev-%d"`, status.PolicyRevision)
	}
	return status, etag, body, nil
}

func resolveILBIfMatch(ctx context.Context, ep, explicit string, hasExplicit bool) (string, error) {
	if hasExplicit {
		return normalizeIfMatch(explicit)
	}
	_, etag, _, err := fetchCurrentILBStatus(ctx, ep)
	if err != nil {
		return "", fmt.Errorf("auto-fetch current ILB policy ETag: %w", err)
	}
	return normalizeIfMatch(etag)
}

func doILBMutation(ctx context.Context, ep, method, path string, payload []byte, etag string, dryRun bool) ([]byte, error) {
	rawurl := ep + path
	if dryRun {
		rawurl += "?dry_run=true"
	}
	hdr := http.Header{"If-Match": {etag}}
	body, err := apiDoRead(ctx, method, rawurl, path, payload, hdr, dryRun)
	if err != nil {
		if statusErr, ok := errors.AsType[*httpStatusError](err); ok && statusErr.statusCode == http.StatusPreconditionFailed {
			return nil, fmt.Errorf("%w (policy revision changed concurrently; run `chef-cli ilb status` and retry)", statusErr)
		}
		return nil, err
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

func decodeILBShadowRequest(raw []byte, fs *pflag.FlagSet, minObs, minWin int64) (controlsvc.StageShadowILBPolicyRequest, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return controlsvc.StageShadowILBPolicyRequest{}, fmt.Errorf("parse shadow policy JSON: %w", err)
	}
	var req controlsvc.StageShadowILBPolicyRequest
	if _, hasPolicy := envelope["policy"]; hasPolicy {
		if err := json.Unmarshal(raw, &req); err != nil {
			return controlsvc.StageShadowILBPolicyRequest{}, fmt.Errorf("parse stage shadow request: %w", err)
		}
	} else {
		var pol ilb.PolicyConfig
		if err := json.Unmarshal(raw, &pol); err != nil {
			return controlsvc.StageShadowILBPolicyRequest{}, fmt.Errorf("parse ILB PolicyConfig: %w", err)
		}
		req.Policy = pol
	}
	if fs.Changed("min-observations") {
		if minObs < 0 {
			return controlsvc.StageShadowILBPolicyRequest{}, fmt.Errorf("--min-observations must be >= 0")
		}
		req.MinObservations = minObs
	}
	if fs.Changed("min-window-sec") {
		if minWin < 0 {
			return controlsvc.StageShadowILBPolicyRequest{}, fmt.Errorf("--min-window-sec must be >= 0")
		}
		req.MinObservationWindowS = minWin
	}
	return req, nil
}

func readGuardrailsFile(path string, stdin io.Reader) (controlsvc.ILBSLOGuardrails, error) {
	raw, err := readInput(path, stdin)
	if err != nil {
		return controlsvc.ILBSLOGuardrails{}, fmt.Errorf("read %s: %w", path, err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return controlsvc.ILBSLOGuardrails{}, fmt.Errorf("parse guardrails JSON: %w", err)
	}
	if inner, ok := envelope["slo_guardrails"]; ok {
		var g controlsvc.ILBSLOGuardrails
		if err := json.Unmarshal(inner, &g); err != nil {
			return controlsvc.ILBSLOGuardrails{}, fmt.Errorf("parse slo_guardrails: %w", err)
		}
		return g, nil
	}
	var g controlsvc.ILBSLOGuardrails
	if err := json.Unmarshal(raw, &g); err != nil {
		return controlsvc.ILBSLOGuardrails{}, fmt.Errorf("parse ILBSLOGuardrails: %w", err)
	}
	return g, nil
}

func applyGuardrailFlags(fs *pflag.FlagSet, g *controlsvc.ILBSLOGuardrails, enabled bool, maxErrRate, maxFailRate float64, maxErrors, maxPSI, minSamples, soakSec int64) {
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
	return json.Marshal(controlsvc.PromoteShadowILBPolicyRequest{
		MinObservations:       minObs,
		MinObservationWindowS: minWin,
	})
}

func writeILBOutput(w io.Writer, body []byte, asTable bool) error {
	if !asTable {
		return writeBody(w, body)
	}
	var status controlsvc.ILBPolicyStatus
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

func writeILBStatusTable(w io.Writer, st controlsvc.ILBPolicyStatus) error {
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
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", row[0], row[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}
