package onboard

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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
	Status    string `json:"status"`
	Warning   string `json:"warning,omitempty"`
}

type bridgeHandoffAuthEnv struct {
	StaticToken []string `json:"static_token"`
	OAuthM2M    []string `json:"oauth_m2m"`
}

type bridgeHandoff struct {
	ServeCommand string               `json:"serve_command"`
	AuthNote     string               `json:"auth_note"`
	AuthEnvVars  bridgeHandoffAuthEnv `json:"auth_env_vars"`
}

func relativizeBridgePath(bridgeCfgPath, targetPath string) string {
	target := strings.TrimSpace(targetPath)
	if target == "" {
		return ""
	}
	cfgDir := filepath.Dir(bridgeCfgPath)
	if filepath.IsAbs(target) {
		if filepath.IsAbs(cfgDir) {
			if rel, err := filepath.Rel(cfgDir, target); err == nil && !escapesDir(rel) {
				return rel
			}
		}
		return filepath.Clean(target)
	}
	absCfgDir, err1 := filepath.Abs(cfgDir)
	absTarget, err2 := filepath.Abs(target)
	if err1 == nil && err2 == nil {
		if rel, err := filepath.Rel(absCfgDir, absTarget); err == nil {
			if !filepath.IsAbs(bridgeCfgPath) || !escapesDir(rel) {
				return rel
			}
			return absTarget
		}
	}
	if rel, err := filepath.Rel(cfgDir, target); err == nil {
		return rel
	}
	return target
}

func escapesDir(rel string) bool {
	return rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func validateWebhookSecretGenerationPrecondition(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return errors.New("--generate-webhook-secret requires a non-empty --webhook-secret-file path")
	}
	_, err := os.Stat(trimmed)
	if err == nil {
		return fmt.Errorf("webhook secret file %s already exists; refusing to overwrite", trimmed)
	}
	if !errors.Is(err, os.ErrNotExist) {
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
		return fmt.Errorf("create webhook secret directory for %s: %w", trimmed, err)
	}
	var raw [generatedWebhookSecretBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Errorf("generate webhook secret: %w", err)
	}
	encoded := hex.EncodeToString(raw[:]) + "\n"
	f, err := os.OpenFile(trimmed, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // operator-specified secret output path
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("webhook secret file %s already exists; refusing to overwrite", trimmed)
		}
		return fmt.Errorf("create webhook secret file %s: %w", trimmed, err)
	}
	if _, err := io.WriteString(f, encoded); err != nil {
		_ = f.Close()
		return fmt.Errorf("write webhook secret file %s: %w", trimmed, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close webhook secret file %s: %w", trimmed, err)
	}
	return nil
}

func inspectWebhookSecret(path string) webhookSecretStatus {
	trimmed := strings.TrimSpace(path)
	st := webhookSecretStatus{Path: trimmed}
	if trimmed == "" {
		st.Status = "missing"
		st.Warning = "no --webhook-secret-file configured; chef-bridge serve-webhook requires a non-empty HMAC secret file"
		return st
	}
	info, err := os.Stat(trimmed)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			st.Status = "missing"
			st.Warning = fmt.Sprintf("webhook secret file %s does not exist; create it (mode 0600) or pass --generate-webhook-secret before starting chef-bridge", trimmed)
			return st
		}
		st.Status = "unreadable"
		st.Warning = fmt.Sprintf("webhook secret file %s cannot be accessed: %v", trimmed, err)
		return st
	}
	if info.IsDir() {
		st.Exists = true
		st.Status = "unreadable"
		st.Warning = fmt.Sprintf("webhook secret path %s is a directory, expected a regular file", trimmed)
		return st
	}
	st.Exists = true
	raw, err := os.ReadFile(trimmed) //nolint:gosec // operator-configured secret path checked for non-emptiness only
	if err != nil {
		st.Status = "unreadable"
		st.Warning = fmt.Sprintf("webhook secret file %s is not readable: %v", trimmed, err)
		return st
	}
	if strings.TrimRight(string(raw), "\r\n") == "" {
		st.Status = "empty"
		st.Warning = fmt.Sprintf("webhook secret file %s is empty; populate it with your GitHub webhook HMAC secret before starting chef-bridge", trimmed)
		return st
	}
	st.NonEmpty = true
	st.Status = "ready"
	return st
}

func buildBridgeHandoff(bridgeCfgPath string) bridgeHandoff {
	return bridgeHandoff{
		ServeCommand: "chef-bridge serve-webhook --config " + bridgeCfgPath,
		AuthNote:     "chef-bridge runs as a headless service and does not read chef-cli login keychain sessions; configure CHEF_AUTH_TOKEN or OAuth M2M environment variables before starting it.",
		AuthEnvVars: bridgeHandoffAuthEnv{
			StaticToken: []string{"CHEF_AUTH_TOKEN"},
			OAuthM2M: []string{
				"CHEF_AUTH_TOKEN_URL",
				"CHEF_AUTH_CLIENT_ID",
				"CHEF_AUTH_CLIENT_SECRET_FILE",
			},
		},
	}
}

func writeWebhookSecretSummary(stdout io.Writer, secretStatus webhookSecretStatus) {
	switch secretStatus.Status {
	case "generated":
		_, _ = fmt.Fprintf(stdout, "Generated webhook secret (mode 0600): %s (configure the same secret in your GitHub repository webhook)\n", secretStatus.Path)
	case "ready":
		_, _ = fmt.Fprintf(stdout, "Webhook secret file: %s (ready)\n", secretStatus.Path)
	default:
		_, _ = fmt.Fprintf(stdout, "Warning: %s\n", secretStatus.Warning)
	}
}

func writeBridgeHandoffBlock(stdout io.Writer, handoff bridgeHandoff) {
	_, _ = fmt.Fprintln(stdout, "Bridge M2M auth (required by chef-bridge; chef-cli login keychain is not used):")
	_, _ = fmt.Fprintln(stdout, "  - Static bearer token: export CHEF_AUTH_TOKEN=<token>")
	_, _ = fmt.Fprintln(stdout, "  - Or OAuth M2M:        export CHEF_AUTH_TOKEN_URL=<url> CHEF_AUTH_CLIENT_ID=<id> CHEF_AUTH_CLIENT_SECRET_FILE=<path> (or CHEF_AUTH_CLIENT_SECRET / CHEF_AUTH_PRIVATE_KEY_FILE)")
	_, _ = fmt.Fprintf(stdout, "Start bridge ingress: %s\n", handoff.ServeCommand)
}
