package execcmd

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

// AttemptSummary captures one attempt entry returned by the telemetry job attempts endpoint.
type AttemptSummary struct {
	ID                 string                        `json:"id"`
	State              string                        `json:"state,omitempty"`
	OutcomeClass       *string                       `json:"outcome_class,omitempty"`
	SystemID           string                        `json:"system_id,omitempty"`
	IsolationClass     string                        `json:"isolation_class,omitempty"`
	MeasuredDurationMS *int64                        `json:"measured_duration_ms,omitempty"`
	CacheTelemetry     *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	Outputs            map[string]string             `json:"outputs,omitempty"`
	Summary            string                        `json:"summary,omitempty"`
	Annotations        []domain.AttemptAnnotation    `json:"annotations,omitempty"`
}

// AttemptsPage represents a paginated response of job attempts.
type AttemptsPage struct {
	Items      []AttemptSummary `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

// OutputInputBinding associates an upstream job ID with one parsed output input mapping.
type OutputInputBinding struct {
	JobID string
	Input domain.OutputInput
}

func parseServiceRefFlag(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", fmt.Errorf("invalid --service-ref %q: empty template name", raw)
	}
	if len(name) > 63 || strings.ContainsAny(name, " \t\r\n") {
		return "", fmt.Errorf("invalid --service-ref %q: invalid template name", raw)
	}
	return name, nil
}

// ParseServiceFlag parses an inline sidecar specification in shorthand or JSON form.
func ParseServiceFlag(raw string) (domain.ServiceContainer, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service %q: empty value", raw)
	}
	if strings.HasPrefix(trimmed, "{") {
		var svc domain.ServiceContainer
		if err := json.Unmarshal([]byte(trimmed), &svc); err != nil {
			return domain.ServiceContainer{}, fmt.Errorf("invalid --service JSON: %w", err)
		}
		if strings.TrimSpace(svc.Name) == "" || strings.TrimSpace(svc.Image) == "" {
			return domain.ServiceContainer{}, fmt.Errorf("invalid --service JSON: name and image are required")
		}
		return svc, nil
	}
	name, rest, ok := strings.Cut(trimmed, "=")
	name = strings.TrimSpace(name)
	rest = strings.TrimSpace(rest)
	if !ok || name == "" || rest == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service %q: want <name>=<image>[,port=<n>][,tcp_port=<n>][,cpu=<millis>][,memory=<bytes>] or JSON object", raw)
	}
	parts := strings.Split(rest, ",")
	svc := domain.ServiceContainer{
		Name:  name,
		Image: strings.TrimSpace(parts[0]),
	}
	if svc.Image == "" {
		return domain.ServiceContainer{}, fmt.Errorf("invalid --service %q: empty image", raw)
	}
	for _, opt := range parts[1:] {
		if err := applyServiceOption(&svc, opt, raw); err != nil {
			return domain.ServiceContainer{}, err
		}
	}
	return svc, nil
}

func applyServiceOption(svc *domain.ServiceContainer, opt, raw string) error {
	key, val, ok := strings.Cut(strings.TrimSpace(opt), "=")
	key = strings.TrimSpace(key)
	val = strings.TrimSpace(val)
	if !ok || key == "" || val == "" {
		return fmt.Errorf("invalid --service %q: malformed option %q", raw, opt)
	}
	switch key {
	case "port":
		p, err := parsePort32(val)
		if err != nil {
			return fmt.Errorf("invalid --service %q port: %w", raw, err)
		}
		svc.Ports = append(svc.Ports, p)
	case "tcp_port":
		p, err := parsePort32(val)
		if err != nil {
			return fmt.Errorf("invalid --service %q tcp_port: %w", raw, err)
		}
		if svc.Readiness == nil {
			svc.Readiness = &domain.ServiceReadinessCheck{}
		}
		svc.Readiness.TCPPort = p
	case "cpu", "memory":
		return applyServiceResourceOption(svc, key, val, raw)
	default:
		return fmt.Errorf("invalid --service %q: unknown option %q (want port, tcp_port, cpu, or memory)", raw, key)
	}
	return nil
}

func applyServiceResourceOption(svc *domain.ServiceContainer, key, val, raw string) error {
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil || n <= 0 {
		unit := "millis"
		if key == "memory" {
			unit = "bytes"
		}
		return fmt.Errorf("invalid --service %q %s %q: want positive integer %s", raw, key, val, unit)
	}
	if svc.Resources == nil {
		svc.Resources = &domain.ServiceResources{}
	}
	if key == "cpu" {
		svc.Resources.CPUMillis = n
	} else {
		svc.Resources.MemoryBytes = n
	}
	return nil
}

func parsePort32(raw string) (int32, error) {
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < 1 || n > 65535 {
		return 0, fmt.Errorf("port %q must be between 1 and 65535", raw)
	}
	return int32(n), nil
}

// ParseOutputInputFlag parses <job_id>:<key>[=<env>][@<needs_job_id>][:required].
func ParseOutputInputFlag(raw string) (OutputInputBinding, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: empty value", raw)
	}
	jobID, rest, ok := strings.Cut(trimmed, ":")
	if !ok || strings.TrimSpace(rest) == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: want <job_id>:<key>[=<env>][@<needs_job_id>][:required]", raw)
	}
	jobID = strings.TrimSpace(jobID)
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: %w", raw, err)
	}
	required := false
	spec := rest
	if base, mod, hasMod := strings.Cut(rest, ":"); hasMod {
		spec = base
		switch strings.TrimSpace(mod) {
		case "required", "true":
			required = true
		case "optional", "false":
			required = false
		default:
			return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: unknown modifier %q (want required, optional, true, or false)", raw, mod)
		}
	}
	needsJobID := ""
	if beforeAt, afterAt, hasAt := strings.Cut(spec, "@"); hasAt {
		spec = beforeAt
		needsJobID = strings.TrimSpace(afterAt)
		if needsJobID == "" {
			return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: empty needs_job_id after '@'", raw)
		}
	}
	key, envName, hasEq := strings.Cut(spec, "=")
	key = strings.TrimSpace(key)
	envName = strings.TrimSpace(envName)
	if key == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: empty output key", raw)
	}
	if hasEq && envName == "" {
		return OutputInputBinding{}, fmt.Errorf("invalid --output-input %q: empty env name after '='", raw)
	}
	return OutputInputBinding{
		JobID: jobID,
		Input: domain.OutputInput{
			Key:        key,
			Env:        envName,
			NeedsJobID: needsJobID,
			Required:   required,
		},
	}, nil
}

// MergeJobExecFlags merges --depends-on, --service-ref, --service, and --output-input into a job payload map.
func MergeJobExecFlags(
	doc map[string]any,
	mergeDeps func([]domain.JobDependency, []string) ([]domain.JobDependency, error),
	dependsOn, serviceRefs, services, outputInputs []string,
) error {
	if err := mergeDocDependsAndOutputs(doc, mergeDeps, dependsOn, outputInputs); err != nil {
		return err
	}
	if err := mergeDocServiceRefs(doc, serviceRefs); err != nil {
		return err
	}
	return mergeDocServices(doc, services)
}

func mergeDocDependsAndOutputs(
	doc map[string]any,
	mergeDeps func([]domain.JobDependency, []string) ([]domain.JobDependency, error),
	dependsOn, outputInputs []string,
) error {
	var existingDeps []domain.JobDependency
	if rawDeps, ok := doc["depends_on"]; ok && rawDeps != nil {
		encoded, err := json.Marshal(rawDeps)
		if err != nil {
			return fmt.Errorf("encode existing depends_on: %w", err)
		}
		if err := json.Unmarshal(encoded, &existingDeps); err != nil {
			return fmt.Errorf("decode existing depends_on: %w", err)
		}
	}
	if len(existingDeps) == 0 && len(dependsOn) == 0 && len(outputInputs) == 0 {
		return nil
	}
	merged, err := mergeDeps(existingDeps, dependsOn)
	if err != nil {
		return err
	}
	idxByJob := make(map[string]int, len(merged))
	for i, dep := range merged {
		idxByJob[dep.JobID] = i
	}
	for _, raw := range outputInputs {
		binding, err := ParseOutputInputFlag(raw)
		if err != nil {
			return err
		}
		idx, ok := idxByJob[binding.JobID]
		if !ok {
			if len(merged) >= domain.MaxJobDependencies {
				return fmt.Errorf("too many dependencies (%d, max %d)", len(merged)+1, domain.MaxJobDependencies)
			}
			idx = len(merged)
			merged = append(merged, domain.JobDependency{JobID: binding.JobID})
			idxByJob[binding.JobID] = idx
		}
		merged[idx].OutputInputs = append(merged[idx].OutputInputs, binding.Input)
	}
	doc["depends_on"] = merged
	return nil
}

func mergeDocServiceRefs(doc map[string]any, rawFlags []string) error {
	if len(rawFlags) == 0 {
		return nil
	}
	var existing []string
	if raw, ok := doc["service_refs"]; ok && raw != nil {
		encoded, err := json.Marshal(raw)
		if err != nil {
			return fmt.Errorf("encode existing service_refs: %w", err)
		}
		if err := json.Unmarshal(encoded, &existing); err != nil {
			return fmt.Errorf("decode existing service_refs: %w", err)
		}
	}
	seen := make(map[string]struct{}, len(existing))
	out := append([]string(nil), existing...)
	for _, ref := range existing {
		seen[ref] = struct{}{}
	}
	for _, raw := range rawFlags {
		ref, err := parseServiceRefFlag(raw)
		if err != nil {
			return err
		}
		if _, dup := seen[ref]; dup {
			return fmt.Errorf("duplicate --service-ref %q", ref)
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	doc["service_refs"] = out
	return nil
}

func mergeDocServices(doc map[string]any, rawFlags []string) error {
	if len(rawFlags) == 0 {
		return nil
	}
	var existing []domain.ServiceContainer
	if raw, ok := doc["services"]; ok && raw != nil {
		encoded, err := json.Marshal(raw)
		if err != nil {
			return fmt.Errorf("encode existing services: %w", err)
		}
		if err := json.Unmarshal(encoded, &existing); err != nil {
			return fmt.Errorf("decode existing services: %w", err)
		}
	}
	seen := make(map[string]struct{}, len(existing))
	out := append([]domain.ServiceContainer(nil), existing...)
	for _, svc := range existing {
		seen[svc.Name] = struct{}{}
	}
	for _, raw := range rawFlags {
		svc, err := ParseServiceFlag(raw)
		if err != nil {
			return err
		}
		if _, dup := seen[svc.Name]; dup {
			return fmt.Errorf("duplicate --service name %q", svc.Name)
		}
		seen[svc.Name] = struct{}{}
		out = append(out, svc)
	}
	doc["services"] = out
	return nil
}

// WriteJobAttemptsTable renders a human-readable table of job attempts, cache telemetry, and outputs.
func WriteJobAttemptsTable(w io.Writer, page AttemptsPage) error {
	if len(page.Items) == 0 {
		_, err := fmt.Fprintln(w, "(no attempts)")
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tSTATE\tOUTCOME\tSYSTEM\tCACHE\tOUTPUTS"); err != nil {
		return err
	}
	for _, item := range page.Items {
		outcome := "-"
		if item.OutcomeClass != nil && strings.TrimSpace(*item.OutcomeClass) != "" {
			outcome = *item.OutcomeClass
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			item.ID,
			fallbackDash(item.State),
			outcome,
			fallbackDash(item.SystemID),
			formatAttemptCacheTelemetry(item.CacheTelemetry),
			formatAttemptOutputs(item.Outputs),
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if err := writeAttemptDetails(w, page.Items); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "Next cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeAttemptDetails(w io.Writer, items []AttemptSummary) error {
	for _, item := range items {
		summary := strings.TrimSpace(item.Summary)
		if summary == "" && len(item.Annotations) == 0 {
			continue
		}
		if _, err := fmt.Fprintf(w, "\nAttempt %s:\n", item.ID); err != nil {
			return err
		}
		if summary != "" {
			if _, err := fmt.Fprintf(w, "  Summary:\n"); err != nil {
				return err
			}
			for line := range strings.SplitSeq(summary, "\n") {
				if _, err := fmt.Fprintf(w, "    %s\n", line); err != nil {
					return err
				}
			}
		}
		if len(item.Annotations) > 0 {
			if _, err := fmt.Fprintf(w, "  Annotations (%d):\n", len(item.Annotations)); err != nil {
				return err
			}
			for _, ann := range item.Annotations {
				if _, err := fmt.Fprintf(w, "    [%s] %s\n", strings.ToUpper(string(ann.Level)), formatAttemptAnnotation(ann)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func formatAttemptAnnotation(ann domain.AttemptAnnotation) string {
	var parts []string
	if loc := formatAnnotationLocation(ann); loc != "" {
		parts = append(parts, loc)
	}
	if ann.Title != "" {
		parts = append(parts, ann.Title+":")
	}
	parts = append(parts, ann.Message)
	return strings.Join(parts, " ")
}

func formatAnnotationLocation(ann domain.AttemptAnnotation) string {
	if ann.File == "" {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(ann.File)
	if ann.Line != nil {
		sb.WriteByte(':')
		sb.WriteString(strconv.Itoa(*ann.Line))
		if ann.Col != nil {
			sb.WriteByte(':')
			sb.WriteString(strconv.Itoa(*ann.Col))
		}
	}
	return sb.String()
}

func formatAttemptCacheTelemetry(ct *domain.AttemptCacheTelemetry) string {
	if ct == nil {
		return "-"
	}
	return fmt.Sprintf("hit=%d miss=%d rhit=%d rmiss=%d dl=%dB ul=%dB lat=%dms",
		ct.Hits, ct.Misses, ct.RemoteHits, ct.RemoteMisses,
		ct.RemoteDownloadBytes, ct.RemoteUploadBytes, ct.RemoteLatencyMS,
	)
}

func formatAttemptOutputs(outputs map[string]string) string {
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
		val := outputs[k]
		if len(val) > 32 {
			val = val[:29] + "..."
		}
		parts = append(parts, k+"="+val)
	}
	return strings.Join(parts, ",")
}
