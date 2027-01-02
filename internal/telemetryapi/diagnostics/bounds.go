package diagnostics

import (
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func toServices(services []domain.ServiceContainer) []telemetryhttp.JobDiagnosticsService {
	out := make([]telemetryhttp.JobDiagnosticsService, 0, len(services))
	for _, svc := range services {
		item := telemetryhttp.JobDiagnosticsService{Name: svc.Name, Image: svc.Image}
		if len(svc.Ports) > 0 {
			ports := slices.Clone(svc.Ports)
			item.Ports = &ports
		}
		if svc.Readiness != nil {
			r := svc.Readiness
			item.Readiness = &telemetryhttp.JobDiagnosticsServiceReadiness{
				TcpPort: &r.TCPPort, TimeoutSec: &r.TimeoutSec, IntervalMs: &r.IntervalMs,
			}
		}
		if svc.Resources != nil {
			res := svc.Resources
			item.Resources = &telemetryhttp.JobDiagnosticsServiceResources{
				CpuMillis: &res.CPUMillis, MemoryBytes: &res.MemoryBytes,
			}
		}
		out = append(out, item)
	}
	return out
}

func toDependencies(deps []domain.JobDependency) []telemetryhttp.JobDiagnosticsDependency {
	out := make([]telemetryhttp.JobDiagnosticsDependency, 0, len(deps))
	for _, dep := range deps {
		item := telemetryhttp.JobDiagnosticsDependency{JobId: dep.JobID}
		if dep.AllowFailure {
			af := true
			item.AllowFailure = &af
		}
		if len(dep.OutputInputs) > 0 {
			inputs := make([]telemetryhttp.JobDiagnosticsOutputInput, 0, len(dep.OutputInputs))
			for _, in := range dep.OutputInputs {
				di := telemetryhttp.JobDiagnosticsOutputInput{Key: in.Key}
				if in.Env != "" {
					env := in.Env
					di.Env = &env
				}
				if in.NeedsJobID != "" {
					nj := in.NeedsJobID
					di.NeedsJobId = &nj
				}
				if in.Required {
					req := true
					di.Required = &req
				}
				inputs = append(inputs, di)
			}
			item.OutputInputs = &inputs
		}
		out = append(out, item)
	}
	return out
}

func toResolvedOutputs(resolved *domain.ResolvedJobOutputs, truncated *bool) *telemetryhttp.JobDiagnosticsResolvedOutputs {
	if resolved == nil || (len(resolved.Env) == 0 && len(resolved.Needs) == 0) {
		return nil
	}
	out := &telemetryhttp.JobDiagnosticsResolvedOutputs{}
	if len(resolved.Env) > 0 {
		env := truncateStringMap(resolved.Env, MaxOutputValueBytes, truncated)
		out.Env = &env
	}
	if len(resolved.Needs) > 0 {
		needs := truncateStringMap(resolved.Needs, MaxOutputValueBytes, truncated)
		out.Needs = &needs
	}
	return out
}

func truncateStringMap(src map[string]string, maxBytes int, truncated *bool) map[string]string {
	out := make(map[string]string, len(src))
	for k, v := range src {
		trimmed, cut := truncateUTF8(v, maxBytes)
		if cut {
			*truncated = true
		}
		out[k] = trimmed
	}
	return out
}

func truncateUTF8(s string, maxBytes int) (string, bool) {
	if len(s) <= maxBytes {
		return s, false
	}
	const ellipsis = "..."
	if maxBytes <= len(ellipsis) {
		return ellipsis[:maxBytes], true
	}
	limit := maxBytes - len(ellipsis)
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + ellipsis, true
}

func enforceSizeBudget(diag *telemetryhttp.JobDiagnostics, budget int64) {
	if budget <= 0 || encodedSize(diag) <= budget {
		return
	}
	for len(diag.LatestAttemptLogs) > 0 && encodedSize(diag) > budget {
		drop := max(len(diag.LatestAttemptLogs)/2, 1)
		diag.LatestAttemptLogs = slices.Clone(diag.LatestAttemptLogs[drop:])
		diag.LogTailTruncated = true
	}
	if encodedSize(diag) <= budget {
		return
	}
	shrinkOutputs(diag, 64)
	if encodedSize(diag) <= budget {
		return
	}
	clearOutputs(diag)
}

func shrinkOutputs(diag *telemetryhttp.JobDiagnostics, maxBytes int) {
	if diag.Outputs != nil {
		m := truncateStringMap(*diag.Outputs, maxBytes, &diag.OutputsTruncated)
		diag.Outputs = &m
	}
	if diag.ResolvedOutputs != nil {
		if diag.ResolvedOutputs.Env != nil {
			m := truncateStringMap(*diag.ResolvedOutputs.Env, maxBytes, &diag.OutputsTruncated)
			diag.ResolvedOutputs.Env = &m
		}
		if diag.ResolvedOutputs.Needs != nil {
			m := truncateStringMap(*diag.ResolvedOutputs.Needs, maxBytes, &diag.OutputsTruncated)
			diag.ResolvedOutputs.Needs = &m
		}
	}
	for i := range diag.Attempts {
		if diag.Attempts[i].Outputs != nil {
			m := truncateStringMap(*diag.Attempts[i].Outputs, maxBytes, &diag.OutputsTruncated)
			diag.Attempts[i].Outputs = &m
		}
	}
}

func clearOutputs(diag *telemetryhttp.JobDiagnostics) {
	if diag.Outputs != nil && len(*diag.Outputs) > 0 {
		diag.Outputs = nil
		diag.OutputsTruncated = true
	}
	if diag.ResolvedOutputs != nil {
		diag.ResolvedOutputs = nil
		diag.OutputsTruncated = true
	}
	for i := range diag.Attempts {
		if diag.Attempts[i].Outputs != nil && len(*diag.Attempts[i].Outputs) > 0 {
			diag.Attempts[i].Outputs = nil
			diag.OutputsTruncated = true
		}
	}
}

func encodedSize(v any) int64 {
	raw, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return int64(len(raw))
}
