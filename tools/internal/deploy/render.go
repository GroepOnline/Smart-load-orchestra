package deploy

import (
	"encoding/json"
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
	if err := os.MkdirAll(opts.OutputDir, 0o750); err != nil {
		return EnvironmentProfile{}, fmt.Errorf("create bundle dir %q: %w", opts.OutputDir, err)
	}
	outRoot, err := os.OpenRoot(opts.OutputDir)
	if err != nil {
		return EnvironmentProfile{}, fmt.Errorf("open bundle root %q: %w", opts.OutputDir, err)
	}
	defer func() { _ = outRoot.Close() }()

	if err := copyBundleAssets(outRoot, opts.RepoRoot, profile); err != nil {
		return EnvironmentProfile{}, err
	}

	audience := defaultIfEmpty(opts.Audience, profile.Audience)
	issuer := defaultIfEmpty(opts.OIDCIssuer, profile.OIDCIssuer)
	if err := renderControlPlaneConfig(
		filepath.Join(opts.RepoRoot, "configs", "control-plane.json"),
		filepath.Join(opts.OutputDir, "configs", "control-plane.json"),
		audience,
		dispatchMode,
	); err != nil {
		return EnvironmentProfile{}, err
	}
	if err := patchPlatformPolicyDispatch(
		filepath.Join(opts.OutputDir, "configs", "bootstrap", "platform-policy.json"),
		dispatchMode,
	); err != nil {
		return EnvironmentProfile{}, err
	}

	aclContent, err := RenderValkeyACLFromFile(filepath.Join(opts.RepoRoot, "configs", "valkey-acl.json"), opts.ACLOptions)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	if err := outRoot.WriteFile("users.acl", []byte(aclContent), 0o600); err != nil {
		return EnvironmentProfile{}, fmt.Errorf("write users.acl: %w", err)
	}

	envContent := RenderDotEnv(profile, opts.Manifest, color, dispatchMode, audience, issuer)
	if err := outRoot.WriteFile(".env", []byte(envContent), 0o600); err != nil {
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

func copyBundleAssets(outRoot *os.Root, repoRoot string, profile EnvironmentProfile) error {
	if err := copyFileToRoot(outRoot, filepath.Join(repoRoot, filepath.FromSlash(profile.ComposeRelPath)), "compose.yaml", 0o644); err != nil {
		return fmt.Errorf("copy compose.yaml: %w", err)
	}
	if err := copyFileToRoot(outRoot, filepath.Join(repoRoot, filepath.FromSlash(profile.ValkeyConfPath)), "valkey.conf", 0o644); err != nil {
		return fmt.Errorf("copy valkey.conf: %w", err)
	}
	if err := copyDirToRoot(outRoot, filepath.Join(repoRoot, "configs", "bootstrap"), filepath.Join("configs", "bootstrap")); err != nil {
		return fmt.Errorf("copy bootstrap configs: %w", err)
	}
	if err := copyDirToRoot(outRoot, filepath.Join(repoRoot, "schemas"), "schemas"); err != nil {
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

func renderControlPlaneConfig(srcPath, dstPath, audience, dispatchMode string) error {
	raw, err := os.ReadFile(srcPath) //nolint:gosec // reads repo config file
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
	return writeJSONFile(dstPath, doc)
}

func patchPlatformPolicyDispatch(path, dispatchMode string) error {
	raw, err := os.ReadFile(path) //nolint:gosec // reads generated bundle config
	if err != nil {
		return fmt.Errorf("read platform-policy.json: %w", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("decode platform-policy.json: %w", err)
	}
	doc["dispatch_mode"] = dispatchMode
	return writeJSONFile(path, doc)
}

func copyFileToRoot(root *os.Root, src, relDst string, mode fs.FileMode) error {
	cleanDst := filepath.Clean(relDst)
	if !filepath.IsLocal(cleanDst) {
		return fmt.Errorf("destination path %q escapes bundle root", relDst)
	}
	raw, err := os.ReadFile(src) //nolint:gosec // copies controlled repo deploy files
	if err != nil {
		return err
	}
	if dir := filepath.Dir(cleanDst); dir != "." {
		if err := root.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	return root.WriteFile(cleanDst, raw, mode)
}

func copyDirToRoot(root *os.Root, srcDir, relDstDir string) error {
	return filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		target := filepath.Clean(filepath.Join(relDstDir, rel))
		if !filepath.IsLocal(target) {
			return fmt.Errorf("destination path %q escapes bundle root", target)
		}
		if d.IsDir() {
			return root.MkdirAll(target, 0o750)
		}
		return copyFileToRoot(root, path, target, 0o644)
	})
}
