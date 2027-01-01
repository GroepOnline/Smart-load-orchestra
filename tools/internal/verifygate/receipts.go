// Package verifygate implements the fail-closed local CI parity gate and tree-bound receipt manager.
package verifygate

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var invalidReviewers = map[string]struct{}{
	"none":      {},
	"skip":      {},
	"self-skip": {},
}

// isHex40 reports whether s is a 40-character hexadecimal Git object SHA.
func isHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

// receiptDir resolves the directory where tree-bound verification and review receipts are stored.
func receiptDir(workdir string) (string, error) {
	if envDir := os.Getenv("SLO_GATE_RECEIPT_DIR"); envDir != "" {
		return envDir, nil
	}
	gitDir, err := gitOutput(workdir, "rev-parse", "--git-dir")
	if err != nil {
		return "", fmt.Errorf("cannot resolve git dir: %w", err)
	}
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(workdir, gitDir)
	}
	return filepath.Join(gitDir, "slo-gate"), nil
}

// readField reads a key=value field from a receipt file.
func readField(path, key string) (string, error) {
	f, err := os.Open(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	prefix := key + "="
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if val, ok := strings.CutPrefix(line, prefix); ok {
			return val, nil
		}
	}
	return "", scanner.Err()
}

func writeReceiptAtomic(dir, filename, content string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("create receipt dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, filename+".*")
	if err != nil {
		return fmt.Errorf("create temp receipt: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp receipt: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp receipt: %w", err)
	}
	if err := os.Rename(tmpPath, filepath.Join(dir, filename)); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename receipt: %w", err)
	}
	return nil
}

// WriteVerifyReceipt atomically writes verify.receipt bound to treeSHA.
func WriteVerifyReceipt(rdir, treeSHA, headSHA, branch, checks string, now time.Time) error {
	content := fmt.Sprintf(
		"schema_version=1\nkind=verify\ntree_sha=%s\nhead_sha=%s\nbranch=%s\ntimestamp_utc=%s\nchecks=%s\nstatus=PASS\n",
		treeSHA, headSHA, branch, now.UTC().Format("2006-01-02T15:04:05Z"), checks,
	)
	return writeReceiptAtomic(rdir, "verify.receipt", content)
}

// WriteReviewReceipt atomically writes review.receipt bound to targetTree.
func WriteReviewReceipt(rdir, targetTree, headSHA, reviewer, verdict, summary string, now time.Time) error {
	cleanSummary := strings.NewReplacer("\r", " ", "\n", " ").Replace(summary)
	content := fmt.Sprintf(
		"schema_version=1\nkind=review\ntree_sha=%s\nhead_sha=%s\nreviewer=%s\nverdict=%s\ntimestamp_utc=%s\nsummary=%s\n",
		targetTree, headSHA, reviewer, verdict, now.UTC().Format("2006-01-02T15:04:05Z"), cleanSummary,
	)
	return writeReceiptAtomic(rdir, "review.receipt", content)
}

// ValidateVerifyReceipt checks verify.receipt against targetTree.
func ValidateVerifyReceipt(rdir, targetTree string, stdout io.Writer) error {
	file := filepath.Join(rdir, "verify.receipt")
	info, err := os.Stat(file)
	if err != nil || info.IsDir() || info.Size() == 0 {
		return fmt.Errorf("missing verification receipt (%s) for tree %s; run 'make verify-gate'", file, targetTree)
	}
	schema, _ := readField(file, "schema_version")
	kind, _ := readField(file, "kind")
	status, _ := readField(file, "status")
	gotTree, _ := readField(file, "tree_sha")

	if schema != "1" {
		return fmt.Errorf("invalid verify receipt schema_version=%s", emptyLabel(schema))
	}
	if kind != "verify" {
		return fmt.Errorf("invalid verify receipt kind=%s", emptyLabel(kind))
	}
	if status != "PASS" {
		return fmt.Errorf("verify receipt status is not PASS (%s)", emptyLabel(status))
	}
	if !isHex40(gotTree) {
		return fmt.Errorf("verify receipt has malformed tree_sha=%s", emptyLabel(gotTree))
	}
	if gotTree != targetTree {
		return fmt.Errorf("stale verification receipt: receipt tree_sha=%s != pushed tree=%s; re-run 'make verify-gate'", gotTree, targetTree)
	}
	if stdout != nil {
		_, _ = fmt.Fprintf(stdout, "OK: verify.receipt matches tree %s\n", targetTree)
	}
	return nil
}

// ValidateReviewReceipt checks review.receipt against targetTree.
func ValidateReviewReceipt(rdir, targetTree string, stdout io.Writer) error {
	file := filepath.Join(rdir, "review.receipt")
	info, err := os.Stat(file)
	if err != nil || info.IsDir() || info.Size() == 0 {
		return fmt.Errorf("missing independent pre-push review receipt (%s) for tree %s; run 'make review-receipt REVIEWER=<name>'", file, targetTree)
	}
	schema, _ := readField(file, "schema_version")
	kind, _ := readField(file, "kind")
	verdict, _ := readField(file, "verdict")
	reviewer, _ := readField(file, "reviewer")
	gotTree, _ := readField(file, "tree_sha")

	if err := checkReviewFields(schema, kind, verdict, reviewer, gotTree); err != nil {
		return err
	}
	if gotTree != targetTree {
		return fmt.Errorf("stale review receipt: receipt tree_sha=%s != pushed tree=%s; complete review and re-run 'make review-receipt REVIEWER=<name>'", gotTree, targetTree)
	}
	if stdout != nil {
		_, _ = fmt.Fprintf(stdout, "OK: review.receipt matches tree %s (reviewer=%s)\n", targetTree, reviewer)
	}
	return nil
}

func checkReviewFields(schema, kind, verdict, reviewer, gotTree string) error {
	if schema != "1" {
		return fmt.Errorf("invalid review receipt schema_version=%s", emptyLabel(schema))
	}
	if kind != "review" {
		return fmt.Errorf("invalid review receipt kind=%s", emptyLabel(kind))
	}
	if verdict != "APPROVE" {
		return fmt.Errorf("review receipt verdict is not APPROVE (%s)", emptyLabel(verdict))
	}
	if reviewer == "" {
		return errors.New("review receipt is missing reviewer identity")
	}
	if _, bad := invalidReviewers[reviewer]; bad {
		return fmt.Errorf("review receipt has invalid reviewer identity: %s", reviewer)
	}
	if !isHex40(gotTree) {
		return fmt.Errorf("review receipt has malformed tree_sha=%s", emptyLabel(gotTree))
	}
	return nil
}

func emptyLabel(s string) string {
	if s == "" {
		return "<empty>"
	}
	return s
}

func cmdWriteManifest(args []string, stdout, stderr io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if !isFilePath(filepath.Join(root, "tools/verify-manifest/main.go")) {
		return errors.New("tools/verify-manifest/main.go is missing")
	}
	targetTree, err := gitOutput(root, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return errors.New("cannot resolve HEAD^{tree}")
	}
	rdir, err := receiptDir(root)
	if err != nil {
		return err
	}
	if err := ValidateVerifyReceipt(rdir, targetTree, nil); err != nil {
		return err
	}
	checks, _ := readField(filepath.Join(rdir, "verify.receipt"), "checks")
	if checks == "" {
		checks = "verify-gate"
	}
	cmdArgs := append([]string{"run", "./tools/verify-manifest", "generate", "--checks", checks}, args...)
	return runStreaming(root, os.Environ(), stdout, stderr, "go", cmdArgs...)
}

func cmdCheckManifest(args []string, stdout, stderr io.Writer) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if !isFilePath(filepath.Join(root, "tools/verify-manifest/main.go")) {
		return errors.New("tools/verify-manifest/main.go is missing")
	}
	cmdArgs := append([]string{"run", "./tools/verify-manifest", "verify"}, args...)
	return runStreaming(root, os.Environ(), stdout, stderr, "go", cmdArgs...)
}
