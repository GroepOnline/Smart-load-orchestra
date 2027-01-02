package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func jobDiagnosticsPath(jobID string, logTailLines int, setTail bool) string {
	path := "/v1/telemetry/jobs/" + jobID + "/diagnostics"
	if setTail {
		q := url.Values{}
		q.Set("log_tail_lines", strconv.Itoa(logTailLines))
		path += "?" + q.Encode()
	}
	return path
}

func jobInspectCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job inspect", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	logTailLines := fs.Int("log-tail-lines", 100, "maximum number of trailing log lines from the latest attempt (0..200)")
	jsonOut := fs.Bool("json", false, "output raw JSON diagnostics payload")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job inspect requires exactly one job id")
	}
	if *logTailLines < 0 || *logTailLines > 200 {
		return fmt.Errorf("invalid --log-tail-lines %d: must be in [0, 200]", *logTailLines)
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := jobDiagnosticsPath(jobID, *logTailLines, fs.Changed("log-tail-lines"))
	body, err := telemetryGetJSONBody(ctx, ep.BaseURL, ep.ControlFallback, path)
	if err != nil {
		return err
	}
	if *jsonOut {
		return writeBody(stdout, body)
	}
	var diag telemetryhttp.JobDiagnostics
	if err := json.Unmarshal(body, &diag); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return formatJobDiagnosticsReport(stdout, diag)
}

func formatJobDiagnosticsReport(w io.Writer, d telemetryhttp.JobDiagnostics) error {
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "JOB\t%s (rev %d)\n", d.JobId, d.Revision)
	_, _ = fmt.Fprintf(tw, "STATE\t%s\n", d.State)
	_, _ = fmt.Fprintf(tw, "POOL\t%s\n", optStr(d.PoolId))
	_, _ = fmt.Fprintf(tw, "PROFILE\t%s\n", optStr(d.ProfileId))
	_, _ = fmt.Fprintf(tw, "CACHE STORE\t%s\n", optStr(d.CacheStoreId))
	_, _ = fmt.Fprintf(tw, "PRIORITY\t%d\n", d.Priority)
	_, _ = fmt.Fprintf(tw, "UPDATED\t%s\n", d.UpdatedAt.UTC().Format("2006-01-02T15:04:05Z"))
	if d.LatestAttemptId != nil && *d.LatestAttemptId != "" {
		_, _ = fmt.Fprintf(tw, "LATEST ATTEMPT\t%s\n", *d.LatestAttemptId)
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	writeDiagnosticsSidecars(w, d)
	writeDiagnosticsDependencies(w, d)
	writeDiagnosticsOutputs(w, d)
	if err := writeDiagnosticsAttempts(w, d.Attempts); err != nil {
		return err
	}
	writeDiagnosticsLogs(w, d)
	return nil
}

func writeDiagnosticsSidecars(w io.Writer, d telemetryhttp.JobDiagnostics) {
	refs := optSlice(d.ServiceRefs)
	svcs := optSlice(d.Services)
	if len(refs) == 0 && len(svcs) == 0 {
		return
	}
	_, _ = fmt.Fprintln(w, "\nSIDECARS")
	if len(refs) > 0 {
		_, _ = fmt.Fprintf(w, "  refs: %s\n", strings.Join(refs, ", "))
	}
	for _, svc := range svcs {
		ports := formatPorts(optSlice(svc.Ports))
		_, _ = fmt.Fprintf(w, "  - %s  %s%s\n", svc.Name, svc.Image, ports)
	}
}

func writeDiagnosticsDependencies(w io.Writer, d telemetryhttp.JobDiagnostics) {
	deps := optSlice(d.DependsOn)
	if len(deps) == 0 {
		return
	}
	_, _ = fmt.Fprintln(w, "\nDAG OUTPUT BINDINGS")
	for _, dep := range deps {
		inputs := optSlice(dep.OutputInputs)
		if len(inputs) == 0 {
			_, _ = fmt.Fprintf(w, "  - %s (no output_inputs)\n", dep.JobId)
			continue
		}
		for _, in := range inputs {
			target := formatOutputInputTarget(in)
			_, _ = fmt.Fprintf(w, "  - %s.%s -> %s\n", dep.JobId, in.Key, target)
		}
	}
}

func writeDiagnosticsOutputs(w io.Writer, d telemetryhttp.JobDiagnostics) {
	hasOutputs := d.Outputs != nil && len(*d.Outputs) > 0
	hasEnv := d.ResolvedOutputs != nil && d.ResolvedOutputs.Env != nil && len(*d.ResolvedOutputs.Env) > 0
	hasNeeds := d.ResolvedOutputs != nil && d.ResolvedOutputs.Needs != nil && len(*d.ResolvedOutputs.Needs) > 0
	if !hasOutputs && !hasEnv && !hasNeeds {
		return
	}
	header := "\nOUTPUTS"
	if d.OutputsTruncated {
		header += " (truncated)"
	}
	_, _ = fmt.Fprintln(w, header)
	if hasEnv {
		writeSortedKV(w, "  resolved.env", *d.ResolvedOutputs.Env)
	}
	if hasNeeds {
		writeSortedKV(w, "  resolved.needs", *d.ResolvedOutputs.Needs)
	}
	if hasOutputs {
		writeSortedKV(w, "  job.outputs", *d.Outputs)
	}
}

func writeDiagnosticsAttempts(w io.Writer, attempts []telemetryhttp.JobDiagnosticsAttempt) error {
	_, _ = fmt.Fprintln(w, "\nATTEMPTS")
	if len(attempts) == 0 {
		_, _ = fmt.Fprintln(w, "  (none)")
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  ATTEMPT\tSTATE\tSYSTEM\tDURATION\tCACHE\tOUTPUTS")
	for _, att := range attempts {
		dur := "-"
		if att.MeasuredDurationMs != nil {
			dur = fmt.Sprintf("%dms", *att.MeasuredDurationMs)
		}
		outCount := 0
		if att.Outputs != nil {
			outCount = len(*att.Outputs)
		}
		_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%d\n",
			att.Id, att.State, att.SystemId, dur, formatCacheSummary(att.CacheTelemetry), outCount)
	}
	return tw.Flush()
}

func writeDiagnosticsLogs(w io.Writer, d telemetryhttp.JobDiagnostics) {
	header := "\nLATEST ATTEMPT LOGS"
	if d.LogTailTruncated {
		header += " (tail truncated)"
	}
	_, _ = fmt.Fprintln(w, header)
	if len(d.LatestAttemptLogs) == 0 {
		_, _ = fmt.Fprintln(w, "  (no logs)")
		return
	}
	for _, rec := range d.LatestAttemptLogs {
		_, _ = fmt.Fprintf(w, "  [%d] %s\n", rec.Offset, rec.Message)
	}
}

func formatCacheSummary(ct *telemetryhttp.JobDiagnosticsCacheTelemetry) string {
	if ct == nil {
		return "-"
	}
	hits := optInt64(ct.Hits)
	misses := optInt64(ct.Misses)
	rHits := optInt64(ct.RemoteHits)
	rMisses := optInt64(ct.RemoteMisses)
	total := hits + misses
	pct := 0
	if total > 0 {
		pct = int((hits * 100) / total)
	}
	return fmt.Sprintf("%d%% (%d/%d local, %d/%d remote)", pct, hits, total, rHits, rHits+rMisses)
}

func formatOutputInputTarget(in telemetryhttp.JobDiagnosticsOutputInput) string {
	parts := make([]string, 0, 3)
	if in.Env != nil && *in.Env != "" {
		parts = append(parts, "env:"+*in.Env)
	}
	if in.NeedsJobId != nil && *in.NeedsJobId != "" {
		parts = append(parts, "needs:"+*in.NeedsJobId)
	}
	if in.Required != nil && *in.Required {
		parts = append(parts, "required")
	}
	if len(parts) == 0 {
		return "(default)"
	}
	return strings.Join(parts, ", ")
}

func writeSortedKV(w io.Writer, prefix string, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		_, _ = fmt.Fprintf(w, "%s.%s = %s\n", prefix, k, m[k])
	}
}

func formatPorts(ports []int32) string {
	if len(ports) == 0 {
		return ""
	}
	strs := make([]string, len(ports))
	for i, p := range ports {
		strs[i] = strconv.FormatInt(int64(p), 10)
	}
	return " ports=[" + strings.Join(strs, ",") + "]"
}

func optStr(p *string) string {
	if p == nil || strings.TrimSpace(*p) == "" {
		return "-"
	}
	return *p
}

func optInt64(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

func optSlice[T any](p *[]T) []T {
	if p == nil {
		return nil
	}
	return *p
}
