package deploy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// RenderBundleOptions configures generation of a self-contained deployment bundle directory.
type RenderBundleOptions struct {
	RepoRoot     string
	OutputDir    string
	Environment  string
	Color        string
	DispatchMode string
	Audience     string
	OIDCIssuer   string
	RedisAddr    string
	CanaryPolicy string
	Manifest     ImageManifest
	ACLOptions   ValkeyACLOptions
}

type resolvedRenderOptions struct {
	profile      EnvironmentProfile
	dispatchMode string
	color        string
	redisAddr    string
	canaryPolicy string
}

type stagedBundleFile struct {
	relPath string
	data    []byte
	mode    fs.FileMode
}

// RenderBundle writes a complete, tarball-free deployment bundle for the target environment and color:
// compose.yaml, valkey.conf, users.acl, .env (with pinned @sha256 images), patched configs/control-plane.json,
// patched configs/bootstrap/platform-policy.json, configs/canary/, and schemas/.
// All source inputs are read, validated, and rendered before OutputDir is modified so a failure
// (for example while reading valkey-acl.json or validating canary policy) never leaves a partially updated bundle on disk.
func RenderBundle(opts RenderBundleOptions) (EnvironmentProfile, error) {
	resolved, err := resolveRenderOptions(opts)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	repoRoot, err := os.OpenRoot(opts.RepoRoot)
	if err != nil {
		return EnvironmentProfile{}, fmt.Errorf("open repo root %q: %w", opts.RepoRoot, err)
	}
	defer func() { _ = repoRoot.Close() }()

	files, err := prepareBundleFiles(repoRoot, resolved, opts)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	if err := writeStagedBundle(opts.OutputDir, files); err != nil {
		return EnvironmentProfile{}, err
	}
	return resolved.profile, nil
}

func resolveRenderOptions(opts RenderBundleOptions) (resolvedRenderOptions, error) {
	if err := ValidateManifest(opts.Manifest); err != nil {
		return resolvedRenderOptions{}, err
	}
	profile, err := ProfileForEnvironment(opts.Environment)
	if err != nil {
		return resolvedRenderOptions{}, err
	}
	dispatchMode := opts.DispatchMode
	if strings.TrimSpace(dispatchMode) == "" {
		dispatchMode = profile.DefaultDispatch
	}
	dispatchMode, err = ValidateDispatchMode(dispatchMode)
	if err != nil {
		return resolvedRenderOptions{}, err
	}
	color := strings.ToLower(strings.TrimSpace(opts.Color))
	if color == "" {
		color = ColorBlue
	}
	if color != ColorBlue && color != ColorGreen {
		return resolvedRenderOptions{}, fmt.Errorf("invalid stack color %q (expected blue or green)", opts.Color)
	}
	redisAddr := strings.TrimSpace(opts.RedisAddr)
	if profile.Name == EnvProduction && redisAddr == "" {
		return resolvedRenderOptions{}, errors.New("redis address (ORCHESTRA_REDIS_ADDR) is required for production bundle rendering")
	}
	canaryPolicy, err := resolveCanaryPolicyName(opts.CanaryPolicy)
	if err != nil {
		return resolvedRenderOptions{}, err
	}
	return resolvedRenderOptions{
		profile:      profile,
		dispatchMode: dispatchMode,
		color:        color,
		redisAddr:    redisAddr,
		canaryPolicy: canaryPolicy,
	}, nil
}

func resolveCanaryPolicyName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return DefaultCanaryPolicy, nil
	}
	clean := filepath.Clean(name)
	if !filepath.IsLocal(clean) || filepath.Base(clean) != clean || strings.ContainsAny(name, `/\`) {
		return "", fmt.Errorf("invalid canary policy filename %q (expected a filename under configs/canary/)", raw)
	}
	return clean, nil
}

func prepareBundleFiles(repoRoot *os.Root, resolved resolvedRenderOptions, opts RenderBundleOptions) ([]stagedBundleFile, error) {
	profile := resolved.profile
	composeRaw, err := readRegularFileFromRoot(repoRoot, filepath.FromSlash(profile.ComposeRelPath))
	if err != nil {
		return nil, fmt.Errorf("copy compose.yaml: %w", err)
	}
	valkeyConfRaw, err := readRegularFileFromRoot(repoRoot, filepath.FromSlash(profile.ValkeyConfPath))
	if err != nil {
		return nil, fmt.Errorf("copy valkey.conf: %w", err)
	}
	bootstrapFiles, err := collectDirFromRoot(repoRoot, filepath.Join("configs", "bootstrap"), filepath.Join("configs", "bootstrap"))
	if err != nil {
		return nil, fmt.Errorf("copy bootstrap configs: %w", err)
	}
	canaryFiles, err := collectDirFromRoot(repoRoot, filepath.Join("configs", "canary"), filepath.Join("configs", "canary"))
	if err != nil {
		return nil, fmt.Errorf("copy canary configs: %w", err)
	}
	canaryPolicyRel := filepath.Join("configs", "canary", resolved.canaryPolicy)
	if _, err := readRegularFileFromRoot(repoRoot, canaryPolicyRel); err != nil {
		return nil, fmt.Errorf("read canary policy %s: %w", filepath.ToSlash(canaryPolicyRel), err)
	}
	if _, err := bridgepolicy.LoadCanaryPolicy(filepath.Join(opts.RepoRoot, canaryPolicyRel)); err != nil {
		return nil, fmt.Errorf("validate canary policy %s: %w", filepath.ToSlash(canaryPolicyRel), err)
	}
	schemaFiles, err := collectDirFromRoot(repoRoot, "schemas", "schemas")
	if err != nil {
		return nil, fmt.Errorf("copy schemas: %w", err)
	}

	audience := defaultIfEmpty(opts.Audience, profile.Audience)
	issuer := defaultIfEmpty(opts.OIDCIssuer, profile.OIDCIssuer)
	cpRaw, err := prepareControlPlaneConfig(repoRoot, audience, resolved.dispatchMode)
	if err != nil {
		return nil, err
	}
	policyRel := filepath.Join("configs", "bootstrap", "platform-policy.json")
	policyRaw, err := preparePlatformPolicyConfig(repoRoot, policyRel, resolved.dispatchMode)
	if err != nil {
		return nil, err
	}

	aclContent, err := prepareValkeyACL(repoRoot, opts.ACLOptions)
	if err != nil {
		return nil, err
	}
	envContent := RenderDotEnv(profile, opts.Manifest, resolved.color, resolved.dispatchMode, audience, issuer, resolved.redisAddr, resolved.canaryPolicy)

	files := make([]stagedBundleFile, 0, len(bootstrapFiles)+len(canaryFiles)+len(schemaFiles)+5)
	files = append(files,
		stagedBundleFile{relPath: "compose.yaml", data: composeRaw, mode: 0o644},
		stagedBundleFile{relPath: "valkey.conf", data: valkeyConfRaw, mode: 0o644},
	)
	for _, bf := range bootstrapFiles {
		if bf.relPath == policyRel {
			continue
		}
		files = append(files, bf)
	}
	files = append(files, canaryFiles...)
	files = append(files, schemaFiles...)
	files = append(files,
		stagedBundleFile{relPath: filepath.Join("configs", "control-plane.json"), data: cpRaw, mode: 0o644},
		stagedBundleFile{relPath: policyRel, data: policyRaw, mode: 0o644},
		stagedBundleFile{relPath: "users.acl", data: []byte(aclContent), mode: 0o600},
		stagedBundleFile{relPath: ".env", data: []byte(envContent), mode: 0o600},
	)
	return files, nil
}

func prepareValkeyACL(repoRoot *os.Root, opts ValkeyACLOptions) (string, error) {
	aclRaw, err := readRegularFileFromRoot(repoRoot, filepath.Join("configs", "valkey-acl.json"))
	if err != nil {
		return "", fmt.Errorf("read valkey acl config: %w", err)
	}
	aclContent, err := RenderValkeyACL(aclRaw, opts)
	if err != nil {
		return "", err
	}
	if !opts.AllowPlaceholders {
		if err := ValidateRenderedValkeyACL(aclContent); err != nil {
			return "", err
		}
	}
	return aclContent, nil
}

func writeStagedBundle(outputDir string, files []stagedBundleFile) error {
	if info, err := os.Lstat(outputDir); err == nil {
		if info.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("bundle dir %q is a symlink", outputDir)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("stat bundle dir %q: %w", outputDir, err)
	}
	if err := os.MkdirAll(outputDir, 0o750); err != nil {
		return fmt.Errorf("create bundle dir %q: %w", outputDir, err)
	}
	outRoot, err := os.OpenRoot(outputDir)
	if err != nil {
		return fmt.Errorf("open bundle root %q: %w", outputDir, err)
	}
	defer func() { _ = outRoot.Close() }()

	for _, f := range files {
		if err := validateDestinationPath(outRoot, f.relPath); err != nil {
			return err
		}
	}
	for _, f := range files {
		if err := writeFileToRoot(outRoot, f.relPath, f.data, f.mode); err != nil {
			return fmt.Errorf("write %s: %w", filepath.ToSlash(f.relPath), err)
		}
	}
	return nil
}

// RenderDotEnv builds the .env file pinning all five OCI images by immutable sha256 digest
// and setting blue-green color ports, canary policy, Valkey address, and dispatch mode.
func RenderDotEnv(profile EnvironmentProfile, m ImageManifest, color, dispatchMode, audience, issuer, redisAddr, canaryPolicy string) string {
	serverPort, relayPort, bridgePort := profile.PortsForColor(color)
	otlpGatewayPort := profile.OTLPGatewayPortForColor(color)
	policyName := defaultIfEmpty(canaryPolicy, DefaultCanaryPolicy)
	lines := []string{
		"ORCHESTRA_ENV=" + profile.Name,
		"ORCHESTRA_COLOR=" + color,
		"ORCHESTRA_DISPATCH_MODE=" + dispatchMode,
		"ORCHESTRA_VERSION=" + m.Version,
		"ORCHESTRA_TARGET_SHA=" + m.TargetSHA,
		"ORCHESTRA_AUDIENCE=" + audience,
		"ORCHESTRA_OIDC_ISSUER=" + issuer,
		"ORCHESTRA_CANARY_POLICY=" + policyName,
	}
	if addr := strings.TrimSpace(redisAddr); addr != "" {
		lines = append(lines, "ORCHESTRA_REDIS_ADDR="+addr)
	}
	lines = append(lines,
		fmt.Sprintf("ORCHESTRA_SERVER_PORT=%d", serverPort),
		fmt.Sprintf("ORCHESTRA_RELAY_PORT=%d", relayPort),
		fmt.Sprintf("ORCHESTRA_BRIDGE_PORT=%d", bridgePort),
		fmt.Sprintf("ORCHESTRA_OTLP_GATEWAY_PORT=%d", otlpGatewayPort),
		"CHEF_SERVER_IMAGE="+m.Images[ServiceServer].PinnedRef(),
		"CHEF_RELAY_IMAGE="+m.Images[ServiceRelay].PinnedRef(),
		"CHEF_RUNNER_IMAGE="+m.Images[ServiceRunner].PinnedRef(),
		"CHEF_BRIDGE_IMAGE="+m.Images[ServiceBridge].PinnedRef(),
		"CHEF_OTLP_GATEWAY_IMAGE="+m.Images[ServiceOTLPGateway].PinnedRef(),
	)
	return strings.Join(lines, "\n") + "\n"
}

func prepareControlPlaneConfig(repoRoot *os.Root, audience, dispatchMode string) ([]byte, error) {
	relPath := filepath.Join("configs", "control-plane.json")
	raw, err := readRegularFileFromRoot(repoRoot, relPath)
	if err != nil {
		return nil, fmt.Errorf("read control-plane.json: %w", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("decode control-plane.json: %w", err)
	}
	doc["default_dispatch_mode"] = dispatchMode
	authMap, ok := doc["auth"].(map[string]any)
	if !ok {
		authMap = map[string]any{}
		doc["auth"] = authMap
	}
	authMap["audience"] = audience
	out, err := marshalIndentedJSON(doc)
	if err != nil {
		return nil, err
	}
	var rendered struct {
		DefaultDispatchMode domain.DispatchMode `json:"default_dispatch_mode"`
	}
	if err := json.Unmarshal(out, &rendered); err != nil {
		return nil, fmt.Errorf("validate rendered control-plane.json: %w", err)
	}
	if !rendered.DefaultDispatchMode.Valid() {
		return nil, fmt.Errorf("validate rendered control-plane.json: invalid default_dispatch_mode %q", rendered.DefaultDispatchMode)
	}
	return out, nil
}

func preparePlatformPolicyConfig(repoRoot *os.Root, relPath, dispatchMode string) ([]byte, error) {
	raw, err := readRegularFileFromRoot(repoRoot, relPath)
	if err != nil {
		return nil, fmt.Errorf("read platform-policy.json: %w", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("decode platform-policy.json: %w", err)
	}
	doc["dispatch_mode"] = dispatchMode
	out, err := marshalIndentedJSON(doc)
	if err != nil {
		return nil, err
	}
	var policy domain.PlatformPolicy
	if err := json.Unmarshal(out, &policy); err != nil {
		return nil, fmt.Errorf("validate rendered platform-policy.json: %w", err)
	}
	if err := policy.Validate(); err != nil {
		return nil, fmt.Errorf("validate rendered platform-policy.json: %w", err)
	}
	return out, nil
}

func marshalIndentedJSON(v any) ([]byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return append(raw, '\n'), nil
}

func readRegularFileFromRoot(srcRoot *os.Root, relSrc string) ([]byte, error) {
	cleanSrc := filepath.Clean(relSrc)
	if !filepath.IsLocal(cleanSrc) {
		return nil, fmt.Errorf("source path %q escapes root", relSrc)
	}
	info, err := srcRoot.Lstat(cleanSrc)
	if err != nil {
		return nil, err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("source path %q is a symlink", relSrc)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("source path %q is not a regular file", relSrc)
	}
	return srcRoot.ReadFile(cleanSrc)
}

func validateDestinationPath(dstRoot *os.Root, relDst string) error {
	cleanDst := filepath.Clean(relDst)
	if !filepath.IsLocal(cleanDst) {
		return fmt.Errorf("destination path %q escapes bundle root", relDst)
	}
	parts := strings.Split(filepath.ToSlash(cleanDst), "/")
	cur := ""
	for _, part := range parts {
		if cur == "" {
			cur = part
		} else {
			cur = filepath.Join(cur, part)
		}
		info, err := dstRoot.Lstat(cur)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("destination path %q is a symlink", cur)
		}
	}
	return nil
}

func writeFileToRoot(dstRoot *os.Root, relDst string, data []byte, mode fs.FileMode) error {
	cleanDst := filepath.Clean(relDst)
	if !filepath.IsLocal(cleanDst) {
		return fmt.Errorf("destination path %q escapes bundle root", relDst)
	}
	if dir := filepath.Dir(cleanDst); dir != "." {
		if err := dstRoot.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	if err := validateDestinationPath(dstRoot, cleanDst); err != nil {
		return err
	}
	tmpDst := cleanDst + ".tmp"
	if err := validateDestinationPath(dstRoot, tmpDst); err != nil {
		return err
	}
	if err := dstRoot.WriteFile(tmpDst, data, mode); err != nil {
		return err
	}
	if err := dstRoot.Chmod(tmpDst, mode); err != nil {
		_ = dstRoot.Remove(tmpDst)
		return err
	}
	if err := dstRoot.Rename(tmpDst, cleanDst); err != nil {
		_ = dstRoot.Remove(tmpDst)
		return err
	}
	return nil
}

func collectDirFromRoot(srcRoot *os.Root, relSrcDir, relDstDir string) ([]stagedBundleFile, error) {
	cleanSrcDir := filepath.Clean(relSrcDir)
	if !filepath.IsLocal(cleanSrcDir) {
		return nil, fmt.Errorf("source directory %q escapes root", relSrcDir)
	}
	cleanDstDir := filepath.Clean(relDstDir)
	if !filepath.IsLocal(cleanDstDir) {
		return nil, fmt.Errorf("destination directory %q escapes bundle root", relDstDir)
	}
	srcInfo, err := srcRoot.Lstat(cleanSrcDir)
	if err != nil {
		return nil, err
	}
	if srcInfo.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("source directory %q is a symlink", relSrcDir)
	}
	if !srcInfo.IsDir() {
		return nil, fmt.Errorf("source path %q is not a directory", relSrcDir)
	}
	subRoot, err := srcRoot.OpenRoot(cleanSrcDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = subRoot.Close() }()

	var collected []stagedBundleFile
	err = fs.WalkDir(subRoot.FS(), ".", func(rel string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		entry, ok, err := collectWalkEntry(subRoot, cleanDstDir, rel, d)
		if err != nil {
			return err
		}
		if ok {
			collected = append(collected, entry)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return collected, nil
}

func collectWalkEntry(subRoot *os.Root, cleanDstDir, rel string, d fs.DirEntry) (stagedBundleFile, bool, error) {
	if d.Type()&fs.ModeSymlink != 0 {
		return stagedBundleFile{}, false, fmt.Errorf("source path %q is a symlink", rel)
	}
	if rel == "." || d.IsDir() {
		return stagedBundleFile{}, false, nil
	}
	relLocal := filepath.Clean(filepath.FromSlash(rel))
	if !filepath.IsLocal(relLocal) {
		return stagedBundleFile{}, false, fmt.Errorf("source path %q escapes root", rel)
	}
	target := filepath.Clean(filepath.Join(cleanDstDir, relLocal))
	if !filepath.IsLocal(target) {
		return stagedBundleFile{}, false, fmt.Errorf("destination path %q escapes bundle root", target)
	}
	if !d.Type().IsRegular() {
		return stagedBundleFile{}, false, fmt.Errorf("source path %q is not a regular file", rel)
	}
	raw, err := subRoot.ReadFile(relLocal)
	if err != nil {
		return stagedBundleFile{}, false, err
	}
	return stagedBundleFile{relPath: target, data: raw, mode: 0o644}, true, nil
}
