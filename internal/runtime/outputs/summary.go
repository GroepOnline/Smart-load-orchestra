package outputs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// ChefStepSummaryEnvVar and GitHubStepSummaryEnvVar are the workload environment
// variables carrying the absolute path of the writable per-attempt step summary file.
var (
	ChefStepSummaryEnvVar   = "CHEF_STEP_SUMMARY"
	GitHubStepSummaryEnvVar = "GITHUB_STEP_SUMMARY"
)

// SummaryFilePath returns the canonical per-attempt step summary file path inside workspace.
func SummaryFilePath(workspace string) string {
	if workspace == "" {
		return ""
	}
	return filepath.Join(workspace, "outputs", "chef_step_summary")
}

// PrepareSummaryFile creates a fresh, symlink-free, mode-0600 step summary file inside workspace.
func PrepareSummaryFile(workspace string) (string, error) {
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
	summaryPath := filepath.Join(outputsDir, "chef_step_summary")
	if info, err := os.Lstat(summaryPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", errors.New("runtime: attempt step summary file is not a regular file")
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	f, err := os.OpenFile(summaryPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // path is inside runner-controlled attempt workspace
	if err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return summaryPath, nil
}

func readRegularFileBounded(workspace, filePath string, maxReadBytes int64) ([]byte, bool, error) {
	if filePath == "" {
		return nil, false, nil
	}
	if workspace == "" {
		return nil, false, errors.New("runtime: attempt summary file requires workspace containment root")
	}
	absPath, err := verifyContainment(workspace, filePath)
	if err != nil {
		return nil, false, err
	}
	info, err := os.Lstat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("runtime: stat attempt summary file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, false, errors.New("runtime: attempt summary file must not be a symlink")
	}
	if !info.Mode().IsRegular() {
		return nil, false, errors.New("runtime: attempt summary file must be a regular file")
	}
	f, err := os.Open(absPath) //nolint:gosec // verified regular file inside attempt workspace
	if err != nil {
		return nil, false, fmt.Errorf("runtime: open attempt summary file: %w", err)
	}
	defer func() { _ = f.Close() }()
	fInfo, err := f.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("runtime: fstat attempt summary file: %w", err)
	}
	if !fInfo.Mode().IsRegular() {
		return nil, false, errors.New("runtime: attempt summary file changed to non-regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxReadBytes))
	if err != nil {
		return nil, false, fmt.Errorf("runtime: read attempt summary file: %w", err)
	}
	return data, true, nil
}

// TruncateUTF8 truncates s to at most maxBytes without splitting a multi-byte UTF-8 rune.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// CollectSummary reads, verifies workspace containment, redacts secrets from,
// and bounds a per-attempt Markdown step summary file to 64 KiB UTF-8.
func CollectSummary(workspace, summaryPath string, extraSecrets [][]byte) (string, error) {
	// Read slightly beyond MaxAttemptSummaryBytes so multi-byte UTF-8 boundary
	// checks and secret redaction operate cleanly before final capping.
	maxSummaryReadBytes := int64(domain.MaxAttemptSummaryBytes) * 4
	raw, exists, err := readRegularFileBounded(workspace, summaryPath, maxSummaryReadBytes)
	if err != nil || !exists {
		return "", err
	}
	// If the file exceeded maxSummaryReadBytes, trim any partial trailing rune
	// from the limit cut before validating UTF-8.
	if int64(len(raw)) == maxSummaryReadBytes {
		for len(raw) > 0 && !utf8.Valid(raw) {
			raw = raw[:len(raw)-1]
		}
	}
	text := string(raw)
	if !utf8.ValidString(text) {
		return "", errors.New("runtime: attempt step summary file is not valid UTF-8")
	}
	if strings.ContainsRune(text, '\x00') {
		return "", errors.New("runtime: attempt step summary file contains NUL byte")
	}
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	redactor := redact.DefaultPatternRedactor()
	if len(extraSecrets) > 0 {
		redactor = redact.NewLogRedactor(extraSecrets)
	}
	scrubbed, _ := redact.ScrubStringValue(text)
	scrubbed = redactor.Scrub(scrubbed)
	return TruncateUTF8(scrubbed, domain.MaxAttemptSummaryBytes), nil
}
