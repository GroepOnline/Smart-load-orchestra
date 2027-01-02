// Package jobflags parses repeatable job sidecar/output CLI flags and formats
// attempt telemetry tables for chef-cli.
package jobflags

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ParseDependsOnFlag parses one --depends-on <job_id>[:allow_failure|true|false] flag.
func ParseDependsOnFlag(raw string) (domain.JobDependency, error) {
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

// MergeDependsOnFlags merges existing and CLI-provided --depends-on entries without duplicates.
func MergeDependsOnFlags(existing []domain.JobDependency, rawFlags []string) ([]domain.JobDependency, error) {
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
		dep, err := ParseDependsOnFlag(raw)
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

// OutputInputBinding pairs an upstream job ID with one OutputInput binding.
type OutputInputBinding struct {
	JobID string
	Input domain.OutputInput
}

// ParseServiceRef validates one --service-ref flag value.
func ParseServiceRef(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", fmt.Errorf("invalid --service-ref %q: empty value", raw)
	}
	if strings.ContainsAny(name, " \t\r\n") {
		return "", fmt.Errorf("invalid --service-ref %q: must not contain whitespace", raw)
	}
	return name, nil
}

// MergeServiceRefs merges existing and CLI-provided service_refs without duplicates.
func MergeServiceRefs(existing, rawFlags []string) ([]string, error) {
	var out []string
	seen := make(map[string]struct{})
	for _, ref := range existing {
		name, err := ParseServiceRef(ref)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("duplicate service_ref %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, raw := range rawFlags {
		name, err := ParseServiceRef(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("duplicate --service-ref %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, nil
}

// ParseService parses one --service flag value in either JSON object form or
// shorthand form: <name>=<image>[,port=<n>][,env=<KEY=VAL>].
func ParseService(raw string) (domain.ServiceContainer, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service %q: empty value", raw)
	}
	if strings.HasPrefix(trimmed, "{") {
		return parseServiceJSON(trimmed)
	}
	parts := strings.Split(trimmed, ",")
	name, image, ok := strings.Cut(parts[0], "=")
	name = strings.TrimSpace(name)
	image = strings.TrimSpace(image)
	if !ok || name == "" || image == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service %q: want <name>=<image>[,port=<n>][,env=<K=V>] or JSON", raw)
	}
	svc := domain.ServiceContainer{Name: name, Image: image}
	for _, opt := range parts[1:] {
		if err := parseServiceOption(&svc, opt); err != nil {
			return domain.ServiceContainer{}, err
		}
	}
	return svc, nil
}

func parseServiceJSON(trimmed string) (domain.ServiceContainer, error) {
	var svc domain.ServiceContainer
	if err := json.Unmarshal([]byte(trimmed), &svc); err != nil {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service JSON: %w", err)
	}
	if strings.TrimSpace(svc.Name) == "" || strings.TrimSpace(svc.Image) == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service JSON: name and image are required")
	}
	return svc, nil
}

func parseServiceOption(svc *domain.ServiceContainer, rawOpt string) error {
	opt := strings.TrimSpace(rawOpt)
	if opt == "" {
		return nil
	}
	k, v, hasEq := strings.Cut(opt, "=")
	if !hasEq {
		return fmt.Errorf("invalid --service option %q: want key=value", opt)
	}
	switch strings.TrimSpace(k) {
	case "port":
		p, err := strconv.ParseInt(strings.TrimSpace(v), 10, 32)
		if err != nil || p < 1 || p > 65535 {
			return fmt.Errorf("invalid --service port %q: want 1..65535", v)
		}
		svc.Ports = append(svc.Ports, int32(p))
		return nil
	case "env":
		ek, ev, ok := strings.Cut(v, "=")
		if !ok || strings.TrimSpace(ek) == "" {
			return fmt.Errorf("invalid --service env %q: want KEY=VALUE", v)
		}
		if svc.Env == nil {
			svc.Env = make(map[string]string)
		}
		svc.Env[strings.TrimSpace(ek)] = ev
		return nil
	default:
		return fmt.Errorf("invalid --service option %q: supported options are port and env", k)
	}
}

// MergeServices merges existing and CLI-provided ServiceContainer specs without duplicate names.
func MergeServices(existing []domain.ServiceContainer, rawFlags []string) ([]domain.ServiceContainer, error) {
	var out []domain.ServiceContainer
	seen := make(map[string]struct{})
	for _, svc := range existing {
		if _, dup := seen[svc.Name]; dup {
			return nil, fmt.Errorf("duplicate service %q", svc.Name)
		}
		seen[svc.Name] = struct{}{}
		out = append(out, svc)
	}
	for _, raw := range rawFlags {
		svc, err := ParseService(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[svc.Name]; dup {
			return nil, fmt.Errorf("duplicate --service %q", svc.Name)
		}
		seen[svc.Name] = struct{}{}
		out = append(out, svc)
	}
	return out, nil
}

// ApplyServiceFlagsToDoc merges --service-ref and --service flags into a JSON job document map.
func ApplyServiceFlagsToDoc(doc map[string]any, rawRefs, rawServices []string) error {
	if len(rawRefs) > 0 {
		var existing []string
		if raw, ok := doc["service_refs"]; ok && raw != nil {
			if b, err := json.Marshal(raw); err == nil {
				_ = json.Unmarshal(b, &existing)
			}
		}
		merged, err := MergeServiceRefs(existing, rawRefs)
		if err != nil {
			return err
		}
		doc["service_refs"] = merged
	}
	if len(rawServices) > 0 {
		var existing []domain.ServiceContainer
		if raw, ok := doc["services"]; ok && raw != nil {
			if b, err := json.Marshal(raw); err == nil {
				_ = json.Unmarshal(b, &existing)
			}
		}
		merged, err := MergeServices(existing, rawServices)
		if err != nil {
			return err
		}
		doc["services"] = merged
	}
	return nil
}

// ParseOutputInput parses one --output-input flag value: <job_id>:<key>=<env>[:required].
func ParseOutputInput(raw string) (OutputInputBinding, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: empty value", raw)
	}
	jobID, rest, ok := strings.Cut(trimmed, ":")
	if !ok {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: want <job_id>:<key>=<env>[:required]", raw)
	}
	jobID = strings.TrimSpace(jobID)
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: %w", raw, err)
	}
	required := false
	if strings.HasSuffix(rest, ":required") {
		required = true
		rest = strings.TrimSuffix(rest, ":required")
	}
	key, env, hasEq := strings.Cut(rest, "=")
	key = strings.TrimSpace(key)
	env = strings.TrimSpace(env)
	if !hasEq || key == "" || env == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: want <job_id>:<key>=<env>[:required]", raw)
	}
	return OutputInputBinding{
		JobID: jobID,
		Input: domain.OutputInput{
			Key:      key,
			Env:      env,
			Required: required,
		},
	}, nil
}

// ApplyOutputInputs attaches parsed --output-input bindings onto matching depends_on
// entries, creating a new JobDependency entry when the upstream job is not yet listed.
func ApplyOutputInputs(deps []domain.JobDependency, rawFlags []string) ([]domain.JobDependency, error) {
	if len(rawFlags) == 0 {
		return deps, nil
	}
	out := slices.Clone(deps)
	idxByJob := make(map[string]int, len(out))
	for i, dep := range out {
		idxByJob[dep.JobID] = i
	}
	for _, raw := range rawFlags {
		b, err := ParseOutputInput(raw)
		if err != nil {
			return nil, err
		}
		idx, exists := idxByJob[b.JobID]
		if !exists {
			idx = len(out)
			idxByJob[b.JobID] = idx
			out = append(out, domain.JobDependency{JobID: b.JobID})
		}
		out[idx].OutputInputs = append(out[idx].OutputInputs, b.Input)
	}
	if len(out) > domain.MaxJobDependencies {
		return nil, fmt.Errorf("too many depends_on entries (%d, max %d)", len(out), domain.MaxJobDependencies)
	}
	return out, nil
}

// AttemptRow represents the fields rendered by `chef-cli job attempts --format table`.
type AttemptRow struct {
	ID                 string                        `json:"id"`
	State              string                        `json:"state"`
	SystemID           string                        `json:"system_id,omitempty"`
	MeasuredDurationMS *int64                        `json:"measured_duration_ms,omitempty"`
	CacheTelemetry     *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	Outputs            map[string]string             `json:"outputs,omitempty"`
}

// AttemptListPage is the decoded `/v1/telemetry/jobs/{job_id}/attempts` response.
type AttemptListPage struct {
	Items      []AttemptRow `json:"items"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

// WriteAttemptsTable renders a job attempts page as a human-readable table.
func WriteAttemptsTable(w io.Writer, body []byte) error {
	var page AttemptListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("decode job attempts response: %w", err)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ATTEMPT_ID\tSTATE\tDURATION\tCACHE_HIT_RATIO\tREMOTE_LATENCY\tOUTPUTS"); err != nil {
		return err
	}
	for _, item := range page.Items {
		state := item.State
		if state == "" {
			state = "-"
		}
		if _, err := fmt.Fprintf(
			tw,
			"%s\t%s\t%s\t%s\t%s\t%s\n",
			item.ID,
			state,
			formatDurationMS(item.MeasuredDurationMS),
			formatCacheHitRatio(item.CacheTelemetry),
			formatRemoteLatency(item.CacheTelemetry),
			formatOutputsSummary(item.Outputs),
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func formatDurationMS(ms *int64) string {
	if ms == nil {
		return "-"
	}
	if *ms >= 1000 {
		return fmt.Sprintf("%.2fs", float64(*ms)/1000.0)
	}
	return fmt.Sprintf("%dms", *ms)
}

func formatCacheHitRatio(ct *domain.AttemptCacheTelemetry) string {
	if ct == nil {
		return "-"
	}
	hits := ct.Hits + ct.RemoteHits
	total := hits + ct.Misses + ct.RemoteMisses
	if total <= 0 {
		return "-"
	}
	pct := float64(hits) * 100.0 / float64(total)
	return fmt.Sprintf("%.1f%% (%d/%d)", pct, hits, total)
}

func formatRemoteLatency(ct *domain.AttemptCacheTelemetry) string {
	if ct == nil {
		return "-"
	}
	if ct.RemoteLatencyMS <= 0 && ct.RemoteHits == 0 && ct.RemoteMisses == 0 {
		return "-"
	}
	return fmt.Sprintf("%dms", ct.RemoteLatencyMS)
}

func formatOutputsSummary(outputs map[string]string) string {
	if len(outputs) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(outputs))
	for k := range outputs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := outputs[k]
		if len(v) > 24 {
			v = v[:24] + "..."
		}
		parts = append(parts, k+"="+v)
	}
	joined := strings.Join(parts, ",")
	if len(joined) > 64 {
		return joined[:61] + "..."
	}
	return joined
}
