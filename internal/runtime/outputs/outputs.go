package outputs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// ChefOutputEnvVar and GitHubOutputEnvVar are the workload environment
// variables carrying the absolute path of the writable per-attempt output file.
var (
	ChefOutputEnvVar   = "CHEF_OUTPUT"
	GitHubOutputEnvVar = "GITHUB_OUTPUT"
)

// FilePath returns the canonical per-attempt output file path inside workspace.
func FilePath(workspace string) string {
	if workspace == "" {
		return ""
	}
	return filepath.Join(workspace, "outputs", "chef_output")
}

// PrepareFile creates a fresh, symlink-free, mode-0600 output file inside workspace.
func PrepareFile(workspace string) (string, error) {
	return prepareRegularOutputFile(workspace, "chef_output", "attempt output file")
}

func prepareRegularOutputFile(workspace, filename, label string) (string, error) {
	outputsDir := filepath.Join(workspace, "outputs")
	if err := os.MkdirAll(outputsDir, 0o700); err != nil {
		return "", err
	}
	dirInfo, err := os.Lstat(outputsDir)
	if err != nil {
		return "", err
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return "", errors.New("runtime: attempt outputs directory is not a regular directory")
	}
	filePath := filepath.Join(outputsDir, filename)
	if info, err := os.Lstat(filePath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", errors.New("runtime: " + label + " is not a regular file")
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	f, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // path is inside runner-controlled attempt workspace
	if err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return filePath, nil
}

func verifyContainment(workspace, outputPath string) (string, error) {
	absWorkspace, err := filepath.Abs(workspace)
	if err != nil {
		return "", fmt.Errorf("runtime: resolve attempt workspace: %w", err)
	}
	absPath, err := filepath.Abs(outputPath)
	if err != nil {
		return "", fmt.Errorf("runtime: resolve attempt output file: %w", err)
	}
	rel, err := filepath.Rel(absWorkspace, absPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", errors.New("runtime: attempt output file escapes workspace")
	}
	realWorkspace, err := filepath.EvalSymlinks(absWorkspace)
	if err != nil {
		return "", fmt.Errorf("runtime: eval workspace symlinks: %w", err)
	}
	realParent, err := filepath.EvalSymlinks(filepath.Dir(absPath))
	if err != nil {
		return "", fmt.Errorf("runtime: eval output parent symlinks: %w", err)
	}
	relParent, err := filepath.Rel(realWorkspace, realParent)
	if err != nil || relParent == ".." || strings.HasPrefix(relParent, ".."+string(filepath.Separator)) || filepath.IsAbs(relParent) {
		return "", errors.New("runtime: attempt output parent directory escapes workspace via symlink")
	}
	return absPath, nil
}

func readRegularFile(workspace, outputPath string) ([]byte, bool, error) {
	if outputPath == "" {
		return nil, false, nil
	}
	if workspace == "" {
		return nil, false, errors.New("runtime: attempt output file requires workspace containment root")
	}
	absPath, err := verifyContainment(workspace, outputPath)
	if err != nil {
		return nil, false, err
	}
	info, err := os.Lstat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("runtime: stat attempt output file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, false, errors.New("runtime: attempt output file must not be a symlink")
	}
	if !info.Mode().IsRegular() {
		return nil, false, errors.New("runtime: attempt output file must be a regular file")
	}
	maxReadBytes := int64(domainoutputs.MaxTotalBytes) * 4
	if info.Size() > maxReadBytes {
		return nil, false, fmt.Errorf("runtime: attempt output file exceeds %d byte read limit", maxReadBytes)
	}
	f, err := os.Open(absPath) //nolint:gosec // verified regular file inside attempt workspace
	if err != nil {
		return nil, false, fmt.Errorf("runtime: open attempt output file: %w", err)
	}
	defer func() { _ = f.Close() }()
	fInfo, err := f.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("runtime: fstat attempt output file: %w", err)
	}
	if !fInfo.Mode().IsRegular() {
		return nil, false, errors.New("runtime: attempt output file changed to non-regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxReadBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("runtime: read attempt output file: %w", err)
	}
	if int64(len(data)) > maxReadBytes {
		return nil, false, fmt.Errorf("runtime: attempt output file exceeds %d byte read limit", maxReadBytes)
	}
	return data, true, nil
}

func parseFile(raw string) (map[string]string, error) {
	if !utf8.ValidString(raw) {
		return nil, errors.New("runtime: attempt output file is not valid UTF-8")
	}
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	lines := strings.Split(raw, "\n")
	out := make(map[string]string)
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSuffix(lines[i], "\r")
		if line == "" {
			continue
		}
		eqIdx := strings.IndexByte(line, '=')
		heredocIdx := strings.Index(line, "<<")
		if heredocIdx > 0 && (eqIdx < 0 || heredocIdx < eqIdx) {
			key := strings.TrimSpace(line[:heredocIdx])
			delim := line[heredocIdx+2:]
			if delim == "" {
				return nil, fmt.Errorf("runtime: attempt output key %q has empty heredoc delimiter", key)
			}
			val, nextIdx, err := readHeredoc(lines, i+1, delim, key)
			if err != nil {
				return nil, err
			}
			out[key] = val
			i = nextIdx
			continue
		}
		if eqIdx <= 0 {
			return nil, fmt.Errorf("runtime: malformed attempt output line %d", i+1)
		}
		out[strings.TrimSpace(line[:eqIdx])] = line[eqIdx+1:]
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func readHeredoc(lines []string, start int, delim, key string) (string, int, error) {
	var body []string
	for j := start; j < len(lines); j++ {
		candidate := strings.TrimSuffix(lines[j], "\r")
		if candidate == delim {
			return strings.Join(body, "\n"), j, nil
		}
		body = append(body, candidate)
	}
	return "", start, fmt.Errorf("runtime: unterminated heredoc for attempt output key %q", key)
}

// Collect reads, validates, parses, and redacts a per-attempt output file.
func Collect(workspace, outputPath string, extraSecrets [][]byte) (map[string]string, error) {
	raw, exists, err := readRegularFile(workspace, outputPath)
	if err != nil || !exists {
		return nil, err
	}
	parsed, err := parseFile(string(raw))
	if err != nil || len(parsed) == 0 {
		return nil, err
	}
	redactor := redact.DefaultPatternRedactor()
	if len(extraSecrets) > 0 {
		redactor = redact.NewLogRedactor(extraSecrets)
	}
	for k, v := range parsed {
		if redactor.Scrub(k) != k {
			return nil, errors.New("runtime: attempt output key rejected: contains runtime secret or credential pattern")
		}
		parsed[k] = redactor.Scrub(v)
	}
	sanitized, err := domainoutputs.SanitizeMap(parsed)
	if err != nil {
		return nil, fmt.Errorf("runtime: invalid attempt outputs: %w", err)
	}
	return sanitized, nil
}

// InjectEnv appends resolved upstream output environment variables to env,
// rejecting reserved runtime overrides.
func InjectEnv(env []string, resolved *domain.ResolvedJobOutputs, isForbidden func(string) bool, setVar func([]string, string, string) []string) ([]string, error) {
	if resolved == nil || len(resolved.Env) == 0 {
		return env, nil
	}
	keys := make([]string, 0, len(resolved.Env))
	for k := range resolved.Env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := env
	for _, k := range keys {
		if err := domainoutputs.ValidateEnvName(k, domain.TriggerEnvPrefix); err != nil {
			return nil, fmt.Errorf("runtime: invalid resolved output env %q: %w", k, err)
		}
		if isForbidden != nil && isForbidden(k) {
			return nil, fmt.Errorf("runtime: resolved output env %q may not override reserved runtime variable", k)
		}
		out = setVar(out, k, resolved.Env[k])
	}
	return out, nil
}

// RejectNeedsExpr fails closed if command contains an inline
// ${{ needs.<id>.outputs.<key> }} expression instead of reading upstream
// outputs from process environment variables.
func RejectNeedsExpr(command string) error {
	if !strings.Contains(command, "${{") {
		return nil
	}
	rest := command
	for {
		start := strings.Index(rest, "${{")
		if start < 0 {
			return nil
		}
		afterOpen := rest[start+3:]
		expr, next, hasClose := strings.Cut(afterOpen, "}}")
		if !hasClose {
			if strings.HasPrefix(strings.TrimSpace(afterOpen), "needs.") {
				return errors.New("runtime: inline ${{ needs.<id>.outputs.<key> }} expressions in command are not supported; bind upstream outputs via env: or output_inputs[].env instead")
			}
			return nil
		}
		if strings.HasPrefix(strings.TrimSpace(expr), "needs.") {
			return errors.New("runtime: inline ${{ needs.<id>.outputs.<key> }} expressions in command are not supported; bind upstream outputs via env: or output_inputs[].env instead")
		}
		rest = next
	}
}
