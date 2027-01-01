package onboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/pflag"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type ciRepositoryResult struct {
	Repository     string   `json:"repository"`
	TenantID       string   `json:"tenant_id"`
	Labels         []string `json:"labels"`
	SourceID       string   `json:"source_id"`
	SecretRefID    string   `json:"secret_ref_id"`
	RuleID         string   `json:"rule_id"`
	PoolID         string   `json:"pool_id"`
	PoolName       string   `json:"pool_name"`
	ProfileID      string   `json:"profile_id"`
	TrustTier      string   `json:"trust_tier"`
	DispatchMode   string   `json:"dispatch_mode"`
	CanaryPercent  int64    `json:"canary_percent"`
	ConfigRevision int64    `json:"config_revision"`
	ETag           string   `json:"etag"`
	DryRun         bool     `json:"dry_run"`
}

type bridgeWebhookFileConfig struct {
	SchemaVersion     int    `json:"schema_version"`
	Listen            string `json:"listen"`
	Path              string `json:"path"`
	PolicyPath        string `json:"policy_path"`
	WebhookSecretFile string `json:"webhook_secret_file"`
	Endpoint          string `json:"endpoint"`
	ReadTimeoutMs     int64  `json:"read_timeout_ms"`
	WriteTimeoutMs    int64  `json:"write_timeout_ms"`
	IdleTimeoutMs     int64  `json:"idle_timeout_ms"`
	ControlTimeoutMs  int64  `json:"control_timeout_ms"`
	ShutdownTimeoutMs int64  `json:"shutdown_timeout_ms"`
}

type bridgeOutputOptions struct {
	outputDir        string
	bridgeConfigPath string
	policyFilePath   string
	listen           string
	webhookPath      string
	readTimeout      time.Duration
	writeTimeout     time.Duration
	idleTimeout      time.Duration
	controlTimeout   time.Duration
	shutdownTimeout  time.Duration
}

type githubCIOptions struct {
	endpoint          string
	repo              string
	labelsCSV         string
	tenantID          string
	pool              string
	profile           string
	trustTier         string
	secretRefID       string
	webhookSecretFile string
	dispatchMode      string
	canaryPercent     int64
	hasCanaryPercent  bool
	ifMatch           string
	idemKey           string
	dryRun            bool
	nonInteractive    bool
	bridgeOutputOptions
}

func parseGithubCIFlags(args []string, stderr io.Writer) (githubCIOptions, bool, error) {
	var o githubCIOptions
	fs := pflag.NewFlagSet("onboard github-ci", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.endpoint, "endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	fs.StringVar(&o.repo, "repo", "", "GitHub repository in owner/repo format (required)")
	fs.StringVar(&o.labelsCSV, "labels", "", "comma-separated runner labels to match (required)")
	fs.StringVar(&o.tenantID, "tenant-id", "", "optional tenant identifier (default: repository owner)")
	fs.StringVar(&o.pool, "pool", "", "target pool id (polp_...) or name (default: bootstrapped pool)")
	fs.StringVar(&o.profile, "profile", "", "target execution profile id (prf_...) (default: bootstrapped profile)")
	fs.StringVar(&o.trustTier, "trust-tier", "standard", "source trust tier")
	fs.StringVar(&o.secretRefID, "secret-ref-id", "", "existing SecretRef id (sec_...) instead of creating a new one")
	fs.StringVar(&o.webhookSecretFile, "webhook-secret-file", "/etc/chef-bridge/github-webhook.secret", "path to GitHub webhook HMAC secret file")
	fs.StringVar(&o.dispatchMode, "dispatch-mode", "", "rollout mode (shadow|canary|live; default: cluster policy)")
	fs.Int64Var(&o.canaryPercent, "canary-percent", 0, "canary routing percentage (0-100)")
	fs.StringVar(&o.ifMatch, "if-match", "", `ConfigRevision ETag precondition (default: fetched from onboarding/status)`)
	fs.StringVar(&o.idemKey, "idempotency-key", "", "Idempotency-Key header value (default: generated)")
	fs.StringVar(&o.outputDir, "output-dir", ".", "directory for generated bridge-webhook.json and canary-policy.json")
	fs.StringVar(&o.bridgeConfigPath, "bridge-config", "", "explicit output path for bridge-webhook.json")
	fs.StringVar(&o.policyFilePath, "policy-file", "", "explicit output path for canary-policy.json")
	fs.StringVar(&o.listen, "listen", "127.0.0.1:8085", "listen address written to bridge-webhook.json")
	fs.StringVar(&o.webhookPath, "path", "/github/workflow_job", "webhook ingress path written to bridge-webhook.json")
	fs.DurationVar(&o.readTimeout, "read-timeout", 10*time.Second, "bridge read timeout written to bridge-webhook.json")
	fs.DurationVar(&o.writeTimeout, "write-timeout", 10*time.Second, "bridge write timeout written to bridge-webhook.json")
	fs.DurationVar(&o.idleTimeout, "idle-timeout", 60*time.Second, "bridge idle timeout written to bridge-webhook.json")
	fs.DurationVar(&o.controlTimeout, "control-timeout", 15*time.Second, "bridge control timeout written to bridge-webhook.json")
	fs.DurationVar(&o.shutdownTimeout, "shutdown-timeout", 10*time.Second, "bridge shutdown timeout written to bridge-webhook.json")
	fs.BoolVar(&o.dryRun, "dry-run", false, "validate repository onboarding without persisting or writing files")
	fs.BoolVar(&o.nonInteractive, "non-interactive", false, "emit machine-readable JSON output")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return o, true, nil
		}
		return o, false, err
	}
	if fs.NArg() != 0 {
		return o, false, fmt.Errorf("onboard github-ci takes no positional arguments, got %v", fs.Args())
	}
	o.hasCanaryPercent = fs.Changed("canary-percent")
	return o, false, nil
}

func splitLabelsCSV(raw string) []string {
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func (r runner) githubCICmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, helpShown, err := parseGithubCIFlags(args, stderr)
	if err != nil || helpShown {
		return err
	}
	repo := strings.TrimSpace(o.repo)
	if repo == "" {
		return errors.New("onboard github-ci requires --repo <owner/repo>")
	}
	labels := splitLabelsCSV(o.labelsCSV)
	if len(labels) == 0 {
		return errors.New("onboard github-ci requires --labels <csv> with at least one label")
	}
	ep, err := r.resolveEndpoint(o.endpoint)
	if err != nil {
		return err
	}
	result, err := r.submitCIRepository(ctx, ep, o, repo, labels)
	if err != nil {
		return err
	}
	bridgeCfgPath, policyPath := resolveOutputPaths(o)
	if !o.dryRun {
		if err := writeBridgeArtifacts(bridgeCfgPath, policyPath, ep, o, result); err != nil {
			return err
		}
	}
	return writeCIRepositoryOutput(stdout, o, result, bridgeCfgPath, policyPath)
}

func (r runner) submitCIRepository(ctx context.Context, ep string, o githubCIOptions, repo string, labels []string) (ciRepositoryResult, error) {
	ifMatch := strings.TrimSpace(o.ifMatch)
	if ifMatch == "" {
		st, err := FetchStatus(ctx, ep, r.apiDo)
		if err != nil {
			return ciRepositoryResult{}, err
		}
		ifMatch = st.ETag
	}
	key := strings.TrimSpace(o.idemKey)
	if key == "" {
		var err error
		key, err = generateIdempotencyKey("onboard-github-ci")
		if err != nil {
			return ciRepositoryResult{}, err
		}
	}
	payload, err := json.Marshal(buildCIRepoRequestMap(o, repo, labels))
	if err != nil {
		return ciRepositoryResult{}, err
	}
	targetURL, err := appendDryRunQuery(strings.TrimRight(ep, "/")+CIRepositoryPath, o.dryRun)
	if err != nil {
		return ciRepositoryResult{}, err
	}
	hdr := http.Header{
		"Content-Type":    {"application/json"},
		"If-Match":        {ifMatch},
		"Idempotency-Key": {key},
	}
	res, err := r.apiDo(ctx, http.MethodPost, targetURL, payload, hdr, o.dryRun)
	if err != nil {
		return ciRepositoryResult{}, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return ciRepositoryResult{}, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return ciRepositoryResult{}, fmt.Errorf("POST %s returned HTTP %d: %s", CIRepositoryPath, res.StatusCode, strings.TrimSpace(string(body)))
	}
	var result ciRepositoryResult
	if err := json.Unmarshal(body, &result); err != nil {
		return ciRepositoryResult{}, fmt.Errorf("decode %s: %w", CIRepositoryPath, err)
	}
	return result, nil
}

func writeCIRepositoryOutput(stdout io.Writer, o githubCIOptions, result ciRepositoryResult, bridgeCfgPath, policyPath string) error {
	if o.nonInteractive {
		return writeJSON(stdout, map[string]any{
			"result":             result,
			"bridge_config_path": bridgeCfgPath,
			"canary_policy_path": policyPath,
			"files_written":      !o.dryRun,
		})
	}
	_, _ = fmt.Fprintf(stdout, "Onboarded %s (revision %s, source=%s, rule=%s, pool=%s, profile=%s)\n",
		result.Repository, result.ETag, result.SourceID, result.RuleID, result.PoolID, result.ProfileID)
	if o.dryRun {
		_, _ = fmt.Fprintf(stdout, "Dry-run only; no files written (planned: %s, %s)\n", bridgeCfgPath, policyPath)
		return nil
	}
	_, _ = fmt.Fprintf(stdout, "Wrote Class-C canary policy: %s\n", policyPath)
	_, _ = fmt.Fprintf(stdout, "Wrote Class-C bridge config: %s\n", bridgeCfgPath)
	_, _ = fmt.Fprintf(stdout, "Start bridge ingress: chef-bridge serve-webhook --config %s\n", bridgeCfgPath)
	return nil
}

func buildCIRepoRequestMap(o githubCIOptions, repo string, labels []string) map[string]any {
	reqBody := map[string]any{
		"repository": repo,
		"labels":     labels,
	}
	if v := strings.TrimSpace(o.tenantID); v != "" {
		reqBody["tenant_id"] = v
	}
	if v := strings.TrimSpace(o.pool); v != "" {
		reqBody["pool"] = v
	}
	if v := strings.TrimSpace(o.profile); v != "" {
		reqBody["profile"] = v
	}
	if v := strings.TrimSpace(o.trustTier); v != "" {
		reqBody["trust_tier"] = v
	}
	if v := strings.TrimSpace(o.secretRefID); v != "" {
		reqBody["secret_ref_id"] = v
	} else if v := strings.TrimSpace(o.webhookSecretFile); v != "" {
		reqBody["webhook_secret_uri"] = "file://" + v
	}
	if v := strings.TrimSpace(o.dispatchMode); v != "" {
		reqBody["dispatch_mode"] = v
	}
	if o.hasCanaryPercent {
		reqBody["canary_percent"] = o.canaryPercent
	}
	return reqBody
}

func resolveOutputPaths(o githubCIOptions) (bridgeCfgPath, policyPath string) {
	dir := strings.TrimSpace(o.outputDir)
	if dir == "" {
		dir = "."
	}
	bridgeCfgPath = strings.TrimSpace(o.bridgeConfigPath)
	if bridgeCfgPath == "" {
		bridgeCfgPath = filepath.Join(dir, "bridge-webhook.json")
	}
	policyPath = strings.TrimSpace(o.policyFilePath)
	if policyPath == "" {
		policyPath = filepath.Join(dir, "canary-policy.json")
	}
	return bridgeCfgPath, policyPath
}

func writeBridgeArtifacts(bridgeCfgPath, policyPath, endpoint string, o githubCIOptions, res ciRepositoryResult) error {
	pol := bridgepolicy.CanaryPolicy{
		SchemaVersion: "1.2",
		DispatchMode:  bridgepolicy.DispatchMode(res.DispatchMode),
		CanaryPercent: int(res.CanaryPercent),
		Selectors: []bridgepolicy.CanarySelector{{
			Name:      "onboard-" + strings.ReplaceAll(res.Repository, "/", "-"),
			Repos:     []string{res.Repository},
			Labels:    res.Labels,
			LabelMode: "all",
			Admission: &bridgepolicy.AdmissionMapping{
				TenantID:       res.TenantID,
				PoolID:         res.PoolID,
				SourceID:       res.SourceID,
				ProfileID:      res.ProfileID,
				Priority:       0,
				TrustTier:      res.TrustTier,
				HandoffMode:    string(domain.HandoffJITEphemeral),
				EstimatedUnits: 1,
			},
		}},
	}
	if err := writeJSONFile(policyPath, pol); err != nil {
		return fmt.Errorf("write canary policy %s: %w", policyPath, err)
	}
	bridgeCfg := bridgeWebhookFileConfig{
		SchemaVersion:     1,
		Listen:            strings.TrimSpace(o.listen),
		Path:              strings.TrimSpace(o.webhookPath),
		PolicyPath:        policyPath,
		WebhookSecretFile: strings.TrimSpace(o.webhookSecretFile),
		Endpoint:          strings.TrimRight(endpoint, "/"),
		ReadTimeoutMs:     o.readTimeout.Milliseconds(),
		WriteTimeoutMs:    o.writeTimeout.Milliseconds(),
		IdleTimeoutMs:     o.idleTimeout.Milliseconds(),
		ControlTimeoutMs:  o.controlTimeout.Milliseconds(),
		ShutdownTimeoutMs: o.shutdownTimeout.Milliseconds(),
	}
	if err := writeJSONFile(bridgeCfgPath, bridgeCfg); err != nil {
		return fmt.Errorf("write bridge config %s: %w", bridgeCfgPath, err)
	}
	return nil
}

func writeJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o600)
}
