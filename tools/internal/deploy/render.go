package deploy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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
	Manifest     ImageManifest
	ACLOptions   ValkeyACLOptions
}

// RenderBundle writes a complete, tarball-free deployment bundle for the target environment and color:
// compose.yaml, valkey.conf, users.acl, .env (with pinned @sha256 images), patched configs/control-plane.json,
// patched configs/bootstrap/platform-policy.json, and schemas/.
func RenderBundle(opts RenderBundleOptions) (EnvironmentProfile, error) {
	profile, dispatchMode, color, err := resolveRenderOptions(opts)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	repoRoot, err := os.OpenRoot(opts.RepoRoot)
	if err != nil {
		return EnvironmentProfile{}, fmt.Errorf("open repo root %q: %w", opts.RepoRoot, err)
	}
	defer func() { _ = repoRoot.Close() }()

	if err := os.MkdirAll(opts.OutputDir, 0o750); err != nil {
		return EnvironmentProfile{}, fmt.Errorf("create bundle dir %q: %w", opts.OutputDir, err)
	}
	outRoot, err := os.OpenRoot(opts.OutputDir)
	if err != nil {
		return EnvironmentProfile{}, fmt.Errorf("open bundle root %q: %w", opts.OutputDir, err)
	}
	defer func() { _ = outRoot.Close() }()

	if err := copyBundleAssets(repoRoot, outRoot, profile); err != nil {
		return EnvironmentProfile{}, err
	}

	audience := defaultIfEmpty(opts.Audience, profile.Audience)
	issuer := defaultIfEmpty(opts.OIDCIssuer, profile.OIDCIssuer)
	if err := renderControlPlaneConfig(repoRoot, outRoot, audience, dispatchMode); err != nil {
		return EnvironmentProfile{}, err
	}
	if err := patchPlatformPolicyDispatch(outRoot, dispatchMode); err != nil {
		return EnvironmentProfile{}, err
	}

	aclRaw, err := readRegularFileFromRoot(repoRoot, filepath.Join("configs", "valkey-acl.json"))
	if err != nil {
		return EnvironmentProfile{}, fmt.Errorf("read valkey acl config: %w", err)
	}
	aclContent, err := RenderValkeyACL(aclRaw, opts.ACLOptions)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	if err := writeFileToRoot(outRoot, "users.acl", []byte(aclContent), 0o600); err != nil {
		return EnvironmentProfile{}, fmt.Errorf("write users.acl: %w", err)
	}

	envContent := RenderDotEnv(profile, opts.Manifest, color, dispatchMode, audience, issuer)
	if err := writeFileToRoot(outRoot, ".env", []byte(envContent), 0o600); err != nil {
		return EnvironmentProfile{}, fmt.Errorf("write .env: %w", err)
	}
	return profile, nil
}

func resolveRenderOptions(opts RenderBundleOptions) (EnvironmentProfile, string, string, error) {
	if err := ValidateManifest(opts.Manifest); err != nil {
		return EnvironmentProfile{}, "", "", err
	}
	profile, err := ProfileForEnvironment(opts.Environment)
	if err != nil {
		return EnvironmentProfile{}, "", "", err
	}
	dispatchMode := opts.DispatchMode
	if strings.TrimSpace(dispatchMode) == "" {
		dispatchMode = profile.DefaultDispatch
	}
	dispatchMode, err = ValidateDispatchMode(dispatchMode)
	if err != nil {
		return EnvironmentProfile{}, "", "", err
	}
	color := strings.ToLower(strings.TrimSpace(opts.Color))
	if color == "" {
		color = ColorBlue
	}
	if color != ColorBlue && color != ColorGreen {
		return EnvironmentProfile{}, "", "", fmt.Errorf("invalid stack color %q (expected blue or green)", opts.Color)
	}
	return profile, dispatchMode, color, nil
}

func copyBundleAssets(repoRoot, outRoot *os.Root, profile EnvironmentProfile) error {
	if err := copyFileBetweenRoots(repoRoot, outRoot, filepath.FromSlash(profile.ComposeRelPath), "compose.yaml", 0o644); err != nil {
		return fmt.Errorf("copy compose.yaml: %w", err)
	}
	if err := copyFileBetweenRoots(repoRoot, outRoot, filepath.FromSlash(profile.ValkeyConfPath), "valkey.conf", 0o644); err != nil {
		return fmt.Errorf("copy valkey.conf: %w", err)
	}
	if err := copyDirBetweenRoots(repoRoot, outRoot, filepath.Join("configs", "bootstrap"), filepath.Join("configs", "bootstrap")); err != nil {
		return fmt.Errorf("copy bootstrap configs: %w", err)
	}
	if err := copyDirBetweenRoots(repoRoot, outRoot, "schemas", "schemas"); err != nil {
		return fmt.Errorf("copy schemas: %w", err)
	}
	return nil
}

// RenderDotEnv builds the .env file pinning all four OCI images by immutable sha256 digest
// and setting blue-green color ports and dispatch mode.
func RenderDotEnv(profile EnvironmentProfile, m ImageManifest, color, dispatchMode, audience, issuer string) string {
	serverPort, relayPort, bridgePort := profile.PortsForColor(color)
	lines := []string{
		"ORCHESTRA_ENV=" + profile.Name,
		"ORCHESTRA_COLOR=" + color,
		"ORCHESTRA_DISPATCH_MODE=" + dispatchMode,
		"ORCHESTRA_VERSION=" + m.Version,
		"ORCHESTRA_AUDIENCE=" + audience,
		"ORCHESTRA_OIDC_ISSUER=" + issuer,
		fmt.Sprintf("ORCHESTRA_SERVER_PORT=%d", serverPort),
		fmt.Sprintf("ORCHESTRA_RELAY_PORT=%d", relayPort),
		fmt.Sprintf("ORCHESTRA_BRIDGE_PORT=%d", bridgePort),
		"CHEF_SERVER_IMAGE=" + m.Images[ServiceServer].PinnedRef(),
		"CHEF_RELAY_IMAGE=" + m.Images[ServiceRelay].PinnedRef(),
		"CHEF_RUNNER_IMAGE=" + m.Images[ServiceRunner].PinnedRef(),
		"CHEF_BRIDGE_IMAGE=" + m.Images[ServiceBridge].PinnedRef(),
	}
	return strings.Join(lines, "\n") + "\n"
}

func renderControlPlaneConfig(repoRoot, outRoot *os.Root, audience, dispatchMode string) error {
	relPath := filepath.Join("configs", "control-plane.json")
	raw, err := readRegularFileFromRoot(repoRoot, relPath)
	if err != nil {
		return fmt.Errorf("read control-plane.json: %w", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("decode control-plane.json: %w", err)
	}
	doc["default_dispatch_mode"] = dispatchMode
	authMap, ok := doc["auth"].(map[string]any)
	if !ok {
		authMap = map[string]any{}
		doc["auth"] = authMap
	}
	authMap["audience"] = audience
	authMap["compatibility_audiences"] = []string{}
	return writeJSONFileToRoot(outRoot, relPath, doc, 0o600)
}

func patchPlatformPolicyDispatch(outRoot *os.Root, dispatchMode string) error {
	relPath := filepath.Join("configs", "bootstrap", "platform-policy.json")
	raw, err := readRegularFileFromRoot(outRoot, relPath)
	if err != nil {
		return fmt.Errorf("read platform-policy.json: %w", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("decode platform-policy.json: %w", err)
	}
	doc["dispatch_mode"] = dispatchMode
	return writeJSONFileToRoot(outRoot, relPath, doc, 0o600)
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
	if info, err := dstRoot.Lstat(cleanDst); err == nil {
		if info.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("destination path %q is a symlink", relDst)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := dstRoot.WriteFile(cleanDst, data, mode); err != nil {
		return err
	}
	return dstRoot.Chmod(cleanDst, mode)
}

func writeJSONFileToRoot(dstRoot *os.Root, relDst string, v any, mode fs.FileMode) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileToRoot(dstRoot, relDst, raw, mode)
}

func copyFileBetweenRoots(srcRoot, dstRoot *os.Root, relSrc, relDst string, mode fs.FileMode) error {
	raw, err := readRegularFileFromRoot(srcRoot, relSrc)
	if err != nil {
		return err
	}
	return writeFileToRoot(dstRoot, relDst, raw, mode)
}

func copyDirBetweenRoots(srcRoot, dstRoot *os.Root, relSrcDir, relDstDir string) error {
	cleanSrcDir := filepath.Clean(relSrcDir)
	if !filepath.IsLocal(cleanSrcDir) {
		return fmt.Errorf("source directory %q escapes root", relSrcDir)
	}
	cleanDstDir := filepath.Clean(relDstDir)
	if !filepath.IsLocal(cleanDstDir) {
		return fmt.Errorf("destination directory %q escapes bundle root", relDstDir)
	}
	srcInfo, err := srcRoot.Lstat(cleanSrcDir)
	if err != nil {
		return err
	}
	if srcInfo.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("source directory %q is a symlink", relSrcDir)
	}
	if !srcInfo.IsDir() {
		return fmt.Errorf("source path %q is not a directory", relSrcDir)
	}
	subRoot, err := srcRoot.OpenRoot(cleanSrcDir)
	if err != nil {
		return err
	}
	defer func() { _ = subRoot.Close() }()

	return fs.WalkDir(subRoot.FS(), ".", func(rel string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		return copyWalkEntry(subRoot, dstRoot, cleanDstDir, rel, d)
	})
}

func copyWalkEntry(subRoot, dstRoot *os.Root, cleanDstDir, rel string, d fs.DirEntry) error {
	if d.Type()&fs.ModeSymlink != 0 {
		return fmt.Errorf("source path %q is a symlink", rel)
	}
	if rel == "." {
		return dstRoot.MkdirAll(cleanDstDir, 0o750)
	}
	relLocal := filepath.Clean(filepath.FromSlash(rel))
	if !filepath.IsLocal(relLocal) {
		return fmt.Errorf("source path %q escapes root", rel)
	}
	target := filepath.Clean(filepath.Join(cleanDstDir, relLocal))
	if !filepath.IsLocal(target) {
		return fmt.Errorf("destination path %q escapes bundle root", target)
	}
	if d.IsDir() {
		return dstRoot.MkdirAll(target, 0o750)
	}
	if !d.Type().IsRegular() {
		return fmt.Errorf("source path %q is not a regular file", rel)
	}
	raw, err := subRoot.ReadFile(relLocal)
	if err != nil {
		return err
	}
	return writeFileToRoot(dstRoot, target, raw, 0o644)
}
