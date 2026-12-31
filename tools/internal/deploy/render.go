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

type stagedBundleFile struct {
	relPath string
	data    []byte
	mode    fs.FileMode
}

// RenderBundle writes a complete, tarball-free deployment bundle for the target environment and color:
// compose.yaml, valkey.conf, users.acl, .env (with pinned @sha256 images), patched configs/control-plane.json,
// patched configs/bootstrap/platform-policy.json, and schemas/.
// All source inputs are read, validated, and rendered before OutputDir is modified so a failure
// (for example while reading valkey-acl.json) never leaves a partially updated bundle on disk.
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

	files, err := prepareBundleFiles(repoRoot, profile, opts, dispatchMode, color)
	if err != nil {
		return EnvironmentProfile{}, err
	}
	if err := writeStagedBundle(opts.OutputDir, files); err != nil {
		return EnvironmentProfile{}, err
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

func prepareBundleFiles(repoRoot *os.Root, profile EnvironmentProfile, opts RenderBundleOptions, dispatchMode, color string) ([]stagedBundleFile, error) {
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
	schemaFiles, err := collectDirFromRoot(repoRoot, "schemas", "schemas")
	if err != nil {
		return nil, fmt.Errorf("copy schemas: %w", err)
	}

	audience := defaultIfEmpty(opts.Audience, profile.Audience)
	issuer := defaultIfEmpty(opts.OIDCIssuer, profile.OIDCIssuer)
	cpRaw, err := prepareControlPlaneConfig(repoRoot, audience, dispatchMode)
	if err != nil {
		return nil, err
	}
	policyRel := filepath.Join("configs", "bootstrap", "platform-policy.json")
	policyRaw, err := preparePlatformPolicyConfig(repoRoot, policyRel, dispatchMode)
	if err != nil {
		return nil, err
	}

	aclRaw, err := readRegularFileFromRoot(repoRoot, filepath.Join("configs", "valkey-acl.json"))
	if err != nil {
		return nil, fmt.Errorf("read valkey acl config: %w", err)
	}
	aclContent, err := RenderValkeyACL(aclRaw, opts.ACLOptions)
	if err != nil {
		return nil, err
	}
	envContent := RenderDotEnv(profile, opts.Manifest, color, dispatchMode, audience, issuer)

	files := make([]stagedBundleFile, 0, len(bootstrapFiles)+len(schemaFiles)+5)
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
	files = append(files, schemaFiles...)
	files = append(files,
		stagedBundleFile{relPath: filepath.Join("configs", "control-plane.json"), data: cpRaw, mode: 0o644},
		stagedBundleFile{relPath: policyRel, data: policyRaw, mode: 0o644},
		stagedBundleFile{relPath: "users.acl", data: []byte(aclContent), mode: 0o600},
		stagedBundleFile{relPath: ".env", data: []byte(envContent), mode: 0o600},
	)
	return files, nil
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
	return marshalIndentedJSON(doc)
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
	return marshalIndentedJSON(doc)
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
