// Package onboard implements the `chef-cli onboard` wizard (`status`,
// `first-job`, and `github-ci`), live control-plane default resolution, job
// template rendering, and config-export ETag extraction for guided chef-cli
// onboarding.
package onboard

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// StatusPath is the Control Plane onboarding status route.
	StatusPath = "/v1/control/onboarding/status"
	// CIRepositoryPath is the Control Plane atomic CI repository onboarding route.
	CIRepositoryPath = "/v1/control/onboarding/ci-repository"
	// JobsPath is the Control Plane job admission route.
	JobsPath = "/v1/control/jobs"

	envControlEndpoint = "CHEF_CONTROL_ENDPOINT"
	maxResponseBytes   = 8 << 20
)

// ResolveEndpointFunc resolves the control-plane base URL from flag or environment.
type ResolveEndpointFunc func(flagVal string) (string, error)

// APIDoFunc dispatches an authenticated control-plane HTTP request.
type APIDoFunc func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, dryRun bool) (*http.Response, error)

// Status mirrors GET /v1/control/onboarding/status.
type Status struct {
	Bootstrapped      bool             `json:"bootstrapped"`
	ConfigRevision    int64            `json:"config_revision"`
	ETag              string           `json:"etag"`
	DispatchMode      string           `json:"dispatch_mode"`
	DefaultPoolID     string           `json:"default_pool_id,omitempty"`
	DefaultProfileID  string           `json:"default_profile_id,omitempty"`
	DefaultSourceID   string           `json:"default_source_id,omitempty"`
	Pools             []PoolSummary    `json:"pools"`
	Profiles          []ProfileSummary `json:"profiles"`
	SourceCount       int64            `json:"source_count"`
	SystemCount       int64            `json:"system_count"`
	OnlineSystemCount int64            `json:"online_system_count"`
	RuleCount         int64            `json:"rule_count"`
	ReadinessHints    []string         `json:"readiness_hints"`
}

// PoolSummary mirrors OnboardingPoolSummary.
type PoolSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// ProfileSummary mirrors OnboardingProfileSummary.
type ProfileSummary struct {
	ID          string `json:"id"`
	TimeoutSec  int64  `json:"timeout_sec"`
	CachePolicy string `json:"cache_policy"`
}

type runner struct {
	resolveEndpoint ResolveEndpointFunc
	apiDo           APIDoFunc
}

// Command returns a chef-cli command handler for `chef-cli onboard <subcommand>`.
func Command(resolveEndpoint ResolveEndpointFunc, apiDo APIDoFunc) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	r := runner{resolveEndpoint: resolveEndpoint, apiDo: apiDo}
	return r.run
}

// FetchStatus calls GET /v1/control/onboarding/status and returns the parsed status.
func FetchStatus(ctx context.Context, endpoint string, apiDo APIDoFunc) (Status, error) {
	rawURL := strings.TrimRight(endpoint, "/") + StatusPath
	res, err := apiDo(ctx, http.MethodGet, rawURL, nil, nil, false)
	if err != nil {
		return Status{}, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return Status{}, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return Status{}, fmt.Errorf("GET %s returned HTTP %d: %s", StatusPath, res.StatusCode, strings.TrimSpace(string(body)))
	}
	var st Status
	if err := json.Unmarshal(body, &st); err != nil {
		return Status{}, fmt.Errorf("decode %s: %w", StatusPath, err)
	}
	if st.ETag == "" {
		st.ETag = strings.TrimSpace(res.Header.Get("ETag"))
	}
	return st, nil
}

// GenerateSourceID produces a valid src_<ULID> for smoke-test jobs when no Source is registered yet.
func GenerateSourceID() (string, error) {
	var entropy [10]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", fmt.Errorf("generate source id: %w", err)
	}
	id, err := domain.NewULID(clock.NowUTC().UnixMilli(), entropy)
	if err != nil {
		return "", fmt.Errorf("generate source id: %w", err)
	}
	return "src_" + id.String(), nil
}

func generateIdempotencyKey(prefix string) (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return prefix + "-" + hex.EncodeToString(buf[:]), nil
}

func appendDryRunQuery(rawURL string, dryRun bool) (string, error) {
	if !dryRun {
		return rawURL, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("dry_run", "true")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func readBody(res *http.Response) ([]byte, error) {
	if res == nil || res.Body == nil {
		return nil, nil
	}
	return io.ReadAll(io.LimitReader(res.Body, maxResponseBytes))
}

func onboardUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli onboard status [--non-interactive] [--endpoint <url>]
  chef-cli onboard first-job [--dry-run] [--non-interactive] [--tenant-id <id>] [--pool-id <id>] [--profile-id <id>] [--source-id <id>] [--idempotency-key <key>] [--endpoint <url>]
  chef-cli onboard github-ci [--repo <owner/repo>] [--labels <csv>] [--tenant-id <id>] [--pool <id|name>] [--profile <id>] [--trust-tier <tier>] [--secret-ref-id <id>] [--webhook-secret-file <path>] [--generate-webhook-secret] [--dispatch-mode <shadow|canary|live>] [--canary-percent <0..100>] [--output-dir <dir>] [--bridge-config <path>] [--policy-file <path>] [--if-match <etag>] [--idempotency-key <key>] [--dry-run] [--non-interactive] [--endpoint <url>]
`)
}

func (r runner) run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		onboardUsage(stderr)
		return errors.New("onboard requires a subcommand: status, first-job, or github-ci")
	}
	switch args[0] {
	case "help", "-h", "--help":
		onboardUsage(stdout)
		return nil
	case "status":
		return r.statusCmd(ctx, args[1:], stdout, stderr)
	case "first-job":
		return r.firstJobCmd(ctx, args[1:], stdin, stdout, stderr)
	case "github-ci":
		return r.githubCICmd(ctx, args[1:], stdin, stdout, stderr)
	default:
		onboardUsage(stderr)
		return fmt.Errorf("unknown onboard subcommand %q (want status, first-job, or github-ci)", args[0])
	}
}

type firstJobOptions struct {
	endpoint       string
	tenantID       string
	poolID         string
	profileID      string
	sourceID       string
	idemKey        string
	dryRun         bool
	nonInteractive bool
}

func parseFirstJobFlags(args []string, stderr io.Writer) (firstJobOptions, bool, error) {
	fs := pflag.NewFlagSet("onboard first-job", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	var o firstJobOptions
	fs.StringVar(&o.endpoint, "endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	fs.StringVar(&o.tenantID, "tenant-id", "default", "tenant identifier for the smoke-test job")
	fs.StringVar(&o.poolID, "pool-id", "", "override resolved pool id (polp_...)")
	fs.StringVar(&o.profileID, "profile-id", "", "override resolved execution profile id (prf_...)")
	fs.StringVar(&o.sourceID, "source-id", "", "override resolved source id (src_...)")
	fs.StringVar(&o.idemKey, "idempotency-key", "", "Idempotency-Key header value (default: generated)")
	fs.BoolVar(&o.dryRun, "dry-run", false, "validate the smoke-test job without persisting")
	fs.BoolVar(&o.nonInteractive, "non-interactive", false, "emit machine-readable JSON output")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return o, true, nil
		}
		return o, false, err
	}
	if fs.NArg() != 0 {
		return o, false, fmt.Errorf("onboard first-job takes no positional arguments, got %v", fs.Args())
	}
	return o, false, nil
}

func (r runner) firstJobCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	o, helpShown, err := parseFirstJobFlags(args, stderr)
	if err != nil || helpShown {
		return err
	}
	ep, err := r.resolveEndpoint(o.endpoint)
	if err != nil {
		return err
	}
	status, err := FetchStatus(ctx, ep, r.apiDo)
	if err != nil {
		return err
	}
	resolvedPool, resolvedProfile, resolvedSource, err := resolveFirstJobDefaults(o, status, stdin, stderr)
	if err != nil {
		return err
	}
	jobResp, err := r.submitFirstJob(ctx, ep, o, resolvedPool, resolvedProfile, resolvedSource)
	if err != nil {
		return err
	}
	return writeFirstJobOutput(stdout, o, status, resolvedPool, resolvedProfile, resolvedSource, jobResp)
}

func resolveFirstJobDefaults(o firstJobOptions, status Status, stdin io.Reader, stderr io.Writer) (string, string, string, error) {
	resolvedPool := strings.TrimSpace(o.poolID)
	if resolvedPool == "" {
		resolvedPool = status.DefaultPoolID
	}
	resolvedProfile := strings.TrimSpace(o.profileID)
	if resolvedProfile == "" {
		resolvedProfile = status.DefaultProfileID
	}
	if resolvedPool == "" || resolvedProfile == "" {
		var err error
		resolvedPool, resolvedProfile, err = promptFirstJobDefaults(stdin, stderr, o, status, resolvedPool, resolvedProfile)
		if err != nil {
			return "", "", "", err
		}
	}
	if resolvedPool == "" || resolvedProfile == "" {
		return "", "", "", errors.New("cluster has no bootstrapped pool or execution profile; start chef-server with --bootstrap-write first")
	}
	resolvedSource := strings.TrimSpace(o.sourceID)
	if resolvedSource == "" {
		resolvedSource = status.DefaultSourceID
	}
	if resolvedSource == "" {
		var err error
		resolvedSource, err = GenerateSourceID()
		if err != nil {
			return "", "", "", err
		}
	}
	return resolvedPool, resolvedProfile, resolvedSource, nil
}

func (r runner) submitFirstJob(ctx context.Context, ep string, o firstJobOptions, poolID, profileID, sourceID string) (map[string]any, error) {
	key := strings.TrimSpace(o.idemKey)
	if key == "" {
		var err error
		key, err = generateIdempotencyKey("onboard-first-job")
		if err != nil {
			return nil, err
		}
	}
	jobPayload, err := json.Marshal(map[string]any{
		"tenant_id":       strings.TrimSpace(o.tenantID),
		"pool_id":         poolID,
		"source_id":       sourceID,
		"profile_id":      profileID,
		"priority":        0,
		"trust_tier":      "standard",
		"handoff_mode":    string(domain.HandoffJITEphemeral),
		"estimated_units": 1,
		"idempotency_key": key,
	})
	if err != nil {
		return nil, err
	}
	jobsURL, err := appendDryRunQuery(strings.TrimRight(ep, "/")+JobsPath, o.dryRun)
	if err != nil {
		return nil, err
	}
	hdr := http.Header{
		"Content-Type":    {"application/json"},
		"Idempotency-Key": {key},
	}
	res, err := r.apiDo(ctx, http.MethodPost, jobsURL, jobPayload, hdr, o.dryRun)
	if err != nil {
		return nil, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("POST %s returned HTTP %d: %s", JobsPath, res.StatusCode, strings.TrimSpace(string(body)))
	}
	var jobResp map[string]any
	if err := json.Unmarshal(body, &jobResp); err != nil {
		return nil, fmt.Errorf("decode job response: %w", err)
	}
	return jobResp, nil
}

func writeFirstJobOutput(stdout io.Writer, o firstJobOptions, status Status, poolID, profileID, sourceID string, jobResp map[string]any) error {
	jobID, _ := jobResp["id"].(string)
	if o.nonInteractive {
		return writeJSON(stdout, map[string]any{
			"status":  status,
			"dry_run": o.dryRun,
			"job_id":  jobID,
			"job":     jobResp,
		})
	}
	_, _ = fmt.Fprintf(stdout, "Cluster revision: %s (dispatch_mode=%s, sources=%d, online_systems=%d)\n",
		status.ETag, status.DispatchMode, status.SourceCount, status.OnlineSystemCount)
	_, _ = fmt.Fprintf(stdout, "Resolved defaults: pool=%s profile=%s source=%s\n",
		poolID, profileID, sourceID)
	for _, hint := range status.ReadinessHints {
		_, _ = fmt.Fprintf(stdout, "Hint: %s\n", hint)
	}
	modeLabel := "Submitted"
	if o.dryRun {
		modeLabel = "Validated (dry-run)"
	}
	_, _ = fmt.Fprintf(stdout, "%s smoke-test job: %s\n", modeLabel, jobID)
	return nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
