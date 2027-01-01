package direct

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/GroepOnline/Smart-load-orchestra/configs"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

type initOptions struct {
	repo         string
	labels       []string
	selectorName string
	outDir       string
	policyOut    string
	configOut    string
	listen       string
	path         string
	secretFile   string
	endpoint     string
	force        bool
}

// CmdInit implements `chef-bridge init`, generating starter Class-C canary
// policy and webhook bridge JSON configuration files from embedded data
// templates.
func CmdInit(args []string, stdout, stderr io.Writer) int {
	opts, code := parseInitOptions(args, stderr)
	if code >= 0 {
		return code
	}
	polBytes, cfgBytes, err := renderInitConfigs(opts)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: %v\n", err)
		return 1
	}
	if err := writeInitFile(opts.policyOut, polBytes, opts.force); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: %v\n", err)
		return 1
	}
	if err := writeInitFile(opts.configOut, cfgBytes, opts.force); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: %v\n", err)
		return 1
	}
	if _, err := bridgepolicy.LoadCanaryPolicy(opts.policyOut); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: generated policy failed validation: %v\n", err)
		return 1
	}
	if _, err := LoadWebhookFileConfig(opts.configOut); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: generated bridge config failed validation: %v\n", err)
		return 1
	}
	bridgecontrol.Warn(stdout, "wrote canary policy: %s\nwrote webhook config: %s\n", opts.policyOut, opts.configOut)
	bridgecontrol.Warn(stdout, "next: chef-bridge validate-canary --policy %s\n", opts.policyOut)
	bridgecontrol.Warn(stdout, "next: chef-bridge serve-webhook --config %s --webhook-secret-file <path>\n", opts.configOut)
	return 0
}

func parseInitOptions(args []string, stderr io.Writer) (initOptions, int) {
	fs := bridgecontrol.NewFlagSet("init", stderr)
	repo := fs.String("repo", "", "GitHub repository in owner/repo format (required)")
	labelsCSV := fs.String("labels", "", "comma-separated GitHub runner labels to match (required)")
	selectorName := fs.String("selector-name", "", "optional canary selector name (default: derived from --repo)")
	outDir := fs.String("out-dir", ".", "output directory for generated JSON files")
	policyOut := fs.String("policy-out", "", "override output path for canary policy JSON (default: <out-dir>/canary-policy.json)")
	configOut := fs.String("config-out", "", "override output path for webhook config JSON (default: <out-dir>/bridge-webhook.json)")
	listen := fs.String("listen", "", "optional override for webhook listen address")
	path := fs.String("path", "", "optional override for webhook ingress URL path")
	secretFile := fs.String("webhook-secret-file", "", "optional webhook secret file path written into bridge config")
	endpoint := fs.String("endpoint", "", "optional control-plane endpoint URL written into bridge config")
	force := fs.Bool("force", false, "overwrite existing output files")
	if code := bridgecontrol.ParseFlags(fs, args); code >= 0 {
		return initOptions{}, code
	}
	if fs.NArg() != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge init: unexpected arguments: %v\n", fs.Args())
		return initOptions{}, 1
	}
	opts, err := buildInitOptions(*repo, *labelsCSV, *selectorName, *outDir, *policyOut, *configOut, *listen, *path, *secretFile, *endpoint, *force)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge init: %v\n", err)
		return initOptions{}, 1
	}
	return opts, -1
}

func buildInitOptions(repo, labelsCSV, selectorName, outDir, policyOut, configOut, listen, path, secretFile, endpoint string, force bool) (initOptions, error) {
	repo = strings.TrimSpace(repo)
	if !validInitRepo(repo) {
		return initOptions{}, errors.New("--repo is required and must be in owner/repo format without whitespace")
	}
	labels := parseInitLabels(labelsCSV)
	if len(labels) == 0 {
		return initOptions{}, errors.New("--labels is required and must contain at least one non-empty label")
	}
	selName := strings.TrimSpace(selectorName)
	if selName == "" {
		selName = strings.ReplaceAll(repo, "/", "-")
	}
	dir := strings.TrimSpace(outDir)
	if dir == "" {
		dir = "."
	}
	polPath := strings.TrimSpace(policyOut)
	if polPath == "" {
		polPath = filepath.Join(dir, "canary-policy.json")
	}
	cfgPath := strings.TrimSpace(configOut)
	if cfgPath == "" {
		cfgPath = filepath.Join(dir, "bridge-webhook.json")
	}
	return initOptions{
		repo:         repo,
		labels:       labels,
		selectorName: selName,
		outDir:       dir,
		policyOut:    polPath,
		configOut:    cfgPath,
		listen:       strings.TrimSpace(listen),
		path:         strings.TrimSpace(path),
		secretFile:   strings.TrimSpace(secretFile),
		endpoint:     strings.TrimSpace(endpoint),
		force:        force,
	}, nil
}

func validInitRepo(repo string) bool {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return false
	}
	return strings.IndexFunc(repo, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}

func parseInitLabels(raw string) []string {
	var labels []string
	seen := make(map[string]struct{})
	for part := range strings.SplitSeq(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		labels = append(labels, trimmed)
	}
	return labels
}

func renderInitConfigs(opts initOptions) ([]byte, []byte, error) {
	var pol bridgepolicy.CanaryPolicy
	if err := json.Unmarshal(configs.BridgeCanaryTemplateJSON, &pol); err != nil {
		return nil, nil, fmt.Errorf("decode embedded canary policy template: %w", err)
	}
	if len(pol.Selectors) == 0 {
		return nil, nil, errors.New("embedded canary policy template has no selector")
	}
	pol.Selectors[0].Name = opts.selectorName
	pol.Selectors[0].Repos = []string{opts.repo}
	pol.Selectors[0].Labels = opts.labels

	cfg, err := decodeWebhookFileConfig(configs.BridgeWebhookTemplateJSON)
	if err != nil {
		return nil, nil, fmt.Errorf("decode embedded webhook config template: %w", err)
	}
	cfg.PolicyPath = relativeOrExplicitPolicyPath(opts.configOut, opts.policyOut)
	if opts.listen != "" {
		cfg.Listen = opts.listen
	}
	if opts.path != "" {
		cfg.Path = opts.path
	}
	if opts.secretFile != "" {
		cfg.WebhookSecretFile = opts.secretFile
	}
	if opts.endpoint != "" {
		cfg.Endpoint = opts.endpoint
	}
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}
	polBytes, err := json.MarshalIndent(pol, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("marshal canary policy: %w", err)
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("marshal webhook config: %w", err)
	}
	return append(polBytes, '\n'), append(cfgBytes, '\n'), nil
}

func relativeOrExplicitPolicyPath(configOut, policyOut string) string {
	rel, err := filepath.Rel(filepath.Dir(configOut), policyOut)
	if err != nil || strings.HasPrefix(rel, "..") {
		return policyOut
	}
	return rel
}

func writeInitFile(path string, data []byte, force bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("create parent directory for %s: %w", path, err)
	}
	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if !force {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0o600) //nolint:gosec // operator-specified output path
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("refusing to overwrite existing file %s (pass --force to overwrite)", path)
		}
		return fmt.Errorf("open %s: %w", path, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	return nil
}
