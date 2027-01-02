package onboard

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const generatedWebhookSecretBytes = 32

type webhookSecretStatus struct {
	Path      string `json:"path"`
	Exists    bool   `json:"exists"`
	NonEmpty  bool   `json:"non_empty"`
	Generated bool   `json:"generated"`
	Warning   string `json:"warning,omitempty"`
}

func relativizeConfigPath(bridgeCfgPath, targetPath string) string {
	target := strings.TrimSpace(targetPath)
	if target == "" {
		return ""
	}
	baseDir := filepath.Dir(bridgeCfgPath)
	if filepath.IsAbs(target) {
		rel, err := filepath.Rel(baseDir, target)
		if err != nil || strings.HasPrefix(rel, "..") {
			return target
		}
		return rel
	}
	baseAbs, baseErr := filepath.Abs(baseDir)
	targetAbs, targetErr := filepath.Abs(target)
	if baseErr == nil && targetErr == nil {
		if rel, err := filepath.Rel(baseAbs, targetAbs); err == nil {
			return rel
		}
		return targetAbs
	}
	if rel, err := filepath.Rel(baseDir, target); err == nil {
		return rel
	}
	return target
}

func preflightWebhookSecretGeneration(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return errors.New("--generate-webhook-secret requires a non-empty --webhook-secret-file path")
	}
	if _, err := os.Stat(trimmed); err == nil {
		return fmt.Errorf("refusing to overwrite existing webhook secret file %s", trimmed)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect webhook secret file %s: %w", trimmed, err)
	}
	return nil
}

func generateWebhookSecretFile(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return errors.New("--generate-webhook-secret requires a non-empty --webhook-secret-file path")
	}
	if err := os.MkdirAll(filepath.Dir(trimmed), 0o750); err != nil {
		return fmt.Errorf("create parent directory for webhook secret %s: %w", trimmed, err)
	}
	var raw [generatedWebhookSecretBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Errorf("generate webhook secret: %w", err)
	}
	f, err := os.OpenFile(trimmed, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // operator-specified webhook secret file path
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("refusing to overwrite existing webhook secret file %s", trimmed)
		}
		return fmt.Errorf("create webhook secret file %s: %w", trimmed, err)
	}
	payload := hex.EncodeToString(raw[:]) + "\n"
	if _, err := f.WriteString(payload); err != nil {
		_ = f.Close()
		return fmt.Errorf("write webhook secret file %s: %w", trimmed, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close webhook secret file %s: %w", trimmed, err)
	}
	return nil
}

func inspectWebhookSecretFile(path string, generated bool) webhookSecretStatus {
	trimmed := strings.TrimSpace(path)
	st := webhookSecretStatus{Path: trimmed, Generated: generated}
	if trimmed == "" {
		st.Warning = "webhook secret file path is empty; chef-bridge serve-webhook requires a non-empty HMAC secret file"
		return st
	}
	info, err := os.Stat(trimmed)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			st.Warning = fmt.Sprintf("webhook secret file %s does not exist; create it (or rerun with --generate-webhook-secret) and configure the same HMAC secret in GitHub", trimmed)
			return st
		}
		st.Warning = fmt.Sprintf("cannot inspect webhook secret file %s: %v", trimmed, err)
		return st
	}
	st.Exists = true
	if info.IsDir() {
		st.Warning = fmt.Sprintf("webhook secret file %s is a directory, not a file", trimmed)
		return st
	}
	raw, err := os.ReadFile(trimmed) //nolint:gosec // operator-specified webhook secret file path
	if err != nil {
		st.Warning = fmt.Sprintf("webhook secret file %s is not readable: %v", trimmed, err)
		return st
	}
	if strings.TrimRight(string(raw), "\r\n") == "" {
		st.Warning = fmt.Sprintf("webhook secret file %s is empty; chef-bridge serve-webhook requires a non-empty HMAC secret", trimmed)
		return st
	}
	st.NonEmpty = true
	return st
}
