package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/jobgraph"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/onboard"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/execcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
	serviceRefs := fs.StringArray("service-ref", nil, "profile service template name to attach as sidecar (repeatable)")
	services := fs.StringArray("service", nil, "inline sidecar <name>=<image>[,port=<n>][,tcp_port=<n>][,cpu=<m>][,memory=<b>] or JSON object (repeatable)")
	outputInputs := fs.StringArray("output-input", nil, "upstream output binding <job_id>:<key>[=<env>][@<needs_job_id>][:required] (repeatable)")
	idemKey := fs.String("idempotency-key", "", "Idempotency-Key header value (default: generated)")
	expectedMode := fs.String("expected-dispatch-mode", "", "optional rollout-mode guard (shadow|canary|live)")
	useDefaults := fs.Bool("use-defaults", false, "resolve missing pool/profile/source/tenant defaults from /v1/control/onboarding/status")
	resolveDefaults := fs.Bool("resolve-defaults", false, "resolve omitted pool, profile, source, and tenant IDs from /v1/control/*")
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
	flags, err := resolveJobCreateDefaults(ctx, fs, ep, *file, *resolveDefaults, *useDefaults, jobCreateFlags{
		tenantID:       *tenantID,
		poolID:         *poolID,
		sourceID:       *sourceID,
		profileID:      *profileID,
		priority:       *priority,
		trustTier:      *trustTier,
		handoffMode:    *handoffMode,
		estimatedUnits: *estimatedUnits,
		budgetID:       *budgetID,
		dependsOn:      *dependsOn,
		serviceRefs:    *serviceRefs,
		services:       *services,
		outputInputs:   *outputInputs,
	})
	if err != nil {
		return err
	}
	key, err := resolveIdempotencyKey("create", "", *dryRun, *idemKey, fs.Changed("idempotency-key"))
	if err != nil {
		return err
	}
	flags.idempotencyKey = key
	payload, effectiveKey, generatedKey, err := buildJobCreatePayload(fs, stdin, *file, flags)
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
	return submitJobCreateRequest(ctx, rawurl, payload, effectiveKey, generatedKey, *dryRun, stdout)
}

func resolveJobCreateDefaults(ctx context.Context, fs *pflag.FlagSet, ep, file string, resolveDefaults, useDefaults bool, flags jobCreateFlags) (jobCreateFlags, error) {
	if resolveDefaults && file != "" {
		return jobCreateFlags{}, fmt.Errorf("cannot combine --file with --resolve-defaults")
	}
	if useDefaults && resolveDefaults {
		return jobCreateFlags{}, fmt.Errorf("cannot combine --use-defaults with --resolve-defaults")
	}
	if useDefaults {
		if err := applyOnboardingDefaults(ctx, ep, file, &flags); err != nil {
			return jobCreateFlags{}, err
		}
		return flags, nil
	}
	if !resolveDefaults {
		return flags, nil
	}
	resolved, err := onboard.ResolveJobDefaults(ctx, controlReadFunc(ep), jobDefaultInputs(fs, flags))
	if err != nil {
		return jobCreateFlags{}, err
	}
	flags.tenantID = resolved.TenantID
	flags.poolID = resolved.PoolID
	flags.sourceID = resolved.SourceID
	flags.profileID = resolved.ProfileID
	flags.trustTier = resolved.TrustTier
	return flags, nil
}

func submitJobCreateRequest(ctx context.Context, rawurl string, payload []byte, effectiveKey string, generatedKey, dryRun bool, stdout io.Writer) error {
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("Idempotency-Key", effectiveKey)
	res, err := apiDo(ctx, http.MethodPost, rawurl, payload, hdr, dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, effectiveKey, generatedKey, dryRun)
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return withGeneratedKeyHint(err, effectiveKey, generatedKey, dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, "/v1/control/jobs", res, body), effectiveKey, generatedKey, dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), effectiveKey, generatedKey, dryRun)
}

func applyOnboardingDefaults(ctx context.Context, endpoint, file string, f *jobCreateFlags) error {
	if file != "" {
		return errors.New("cannot combine --use-defaults with --file")
	}
	st, err := onboard.FetchStatus(ctx, endpoint, apiDo)
	if err != nil {
		return err
	}
	if strings.TrimSpace(f.tenantID) == "" {
		f.tenantID = "default"
	}
	if strings.TrimSpace(f.poolID) == "" {
		f.poolID = st.DefaultPoolID
	}
	if strings.TrimSpace(f.profileID) == "" {
		f.profileID = st.DefaultProfileID
	}
	if strings.TrimSpace(f.sourceID) == "" {
		if st.DefaultSourceID != "" {
			f.sourceID = st.DefaultSourceID
		} else {
			srcID, genErr := onboard.GenerateSourceID()
			if genErr != nil {
				return genErr
			}
			f.sourceID = srcID
		}
	}
	return nil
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
	serviceRefs    []string
	services       []string
	outputInputs   []string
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
	if err := execcmd.MergeJobExecFlags(doc, mergeDependsOnFlags, f.dependsOn, f.serviceRefs, f.services, f.outputInputs); err != nil {
		return nil, "", false, err
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return nil, "", false, err
	}
	return encoded, effectiveKey, generatedKey, nil
}

func controlReadFunc(ep string) onboard.ReadFunc {
	return func(ctx context.Context, path string) ([]byte, error) {
		return apiDoRead(ctx, http.MethodGet, ep+path, path, nil, nil, false)
	}
}

func jobDefaultInputs(fs *pflag.FlagSet, f jobCreateFlags) onboard.JobDefaultInputs {
	return onboard.JobDefaultInputs{
		TenantID:         f.tenantID,
		PoolID:           f.poolID,
		SourceID:         f.sourceID,
		ProfileID:        f.profileID,
		Priority:         f.priority,
		TrustTier:        f.trustTier,
		TrustTierChanged: fs.Changed("trust-tier"),
		HandoffMode:      f.handoffMode,
		EstimatedUnits:   f.estimatedUnits,
		BudgetID:         f.budgetID,
	}
}

func jobTemplateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job template", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	tenantID := fs.String("tenant-id", "", "tenant identifier (default: resolved from /v1/control/whoami)")
	poolID := fs.String("pool-id", "", "target pool id (default: resolved from /v1/control/pools)")
	sourceID := fs.String("source-id", "", "source id (default: resolved from /v1/control/sources)")
	profileID := fs.String("profile-id", "", "execution profile id (default: resolved from /v1/control/profiles)")
	priority := fs.Int64("priority", 0, "job scheduling priority")
	trustTier := fs.String("trust-tier", "standard", "job trust tier")
	handoffMode := fs.String("handoff-mode", "jit_ephemeral", "handoff mode (jit_ephemeral|external-ci|http-burst|cd)")
	estimatedUnits := fs.Int64("estimated-units", 1, "estimated execution units")
	budgetID := fs.String("budget-id", "", "optional budget id (bud_...)")
	dependsOn := fs.StringArray("depends-on", nil, "upstream dependency <job_id>[:allow_failure] (repeatable)")
	serviceRefs := fs.StringArray("service-ref", nil, "profile service template name to attach as sidecar (repeatable)")
	services := fs.StringArray("service", nil, "inline sidecar <name>=<image>[,port=<n>][,tcp_port=<n>][,cpu=<m>][,memory=<b>] or JSON object (repeatable)")
	outputInputs := fs.StringArray("output-input", nil, "upstream output binding <job_id>:<key>[=<env>][@<needs_job_id>][:required] (repeatable)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("job template takes no positional arguments, got %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	rendered, err := onboard.BuildJobTemplate(ctx, controlReadFunc(ep), jobDefaultInputs(fs, jobCreateFlags{
		tenantID:       *tenantID,
		poolID:         *poolID,
		sourceID:       *sourceID,
		profileID:      *profileID,
		priority:       *priority,
		trustTier:      *trustTier,
		handoffMode:    *handoffMode,
		estimatedUnits: *estimatedUnits,
		budgetID:       *budgetID,
	}))
	if err != nil {
		return err
	}
	if len(*dependsOn) > 0 || len(*serviceRefs) > 0 || len(*services) > 0 || len(*outputInputs) > 0 {
		var doc map[string]any
		if err := json.Unmarshal(rendered, &doc); err != nil {
			return fmt.Errorf("decode job template: %w", err)
		}
		if err := execcmd.MergeJobExecFlags(doc, mergeDependsOnFlags, *dependsOn, *serviceRefs, *services, *outputInputs); err != nil {
			return err
		}
		encoded, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return fmt.Errorf("encode job template: %w", err)
		}
		rendered = append(encoded, '\n')
	}
	return writeBody(stdout, rendered)
}

func fetchJobGraph(ctx context.Context, ep, jobID, direction string, depth int) (jobgraph.Graph, bool, error) {
	path := jobgraph.BuildPath(jobID, direction, depth)
	res, err := apiDo(ctx, http.MethodGet, ep+path, nil, nil, false)
	if err != nil {
		return jobgraph.Graph{}, false, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return jobgraph.Graph{}, false, err
	}
	if res.StatusCode == http.StatusNotFound && jobgraph.IsNotFoundProblem(res.Header.Get("Content-Type"), body) {
		return jobgraph.Graph{}, false, nil
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return jobgraph.Graph{}, false, responseError(http.MethodGet, path, res, body)
	}
	var graph jobgraph.Graph
	if err := json.Unmarshal(body, &graph); err != nil {
		return jobgraph.Graph{}, false, fmt.Errorf("decode job graph %s: %w", jobID, err)
	}
	return graph, true, nil
}

func jobDepsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job deps", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	format := fs.String("format", "table", "output format (table|tree|mermaid|json)")
	depth := fs.Int("depth", 0, "maximum hop depth in each direction (default: server default)")
	direction := fs.String("direction", "both", "traversal direction (both|upstream|downstream)")
	asJSON := fs.Bool("json", false, "emit dependency report as JSON (alias for --format json)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job deps requires exactly one job id")
	}
	effectiveFormat, err := jobgraph.ResolveFormat(*format, fs.Changed("format"), *asJSON)
	if err != nil {
		return err
	}
	if *depth < 0 {
		return fmt.Errorf("invalid --depth %d: must be >= 0", *depth)
	}
	dir, err := jobgraph.ValidateDirection(*direction)
	if err != nil {
		return err
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	graph, found, err := fetchJobGraph(ctx, ep, jobID, dir, *depth)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("job %s not found", jobID)
	}
	return jobgraph.Render(stdout, graph, effectiveFormat)
}
