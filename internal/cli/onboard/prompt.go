package onboard

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

func isInteractiveInput(r io.Reader) bool {
	if r == nil {
		return false
	}
	if f, ok := r.(*os.File); ok {
		info, err := f.Stat()
		if err != nil {
			return false
		}
		return info.Mode()&os.ModeCharDevice != 0
	}
	return true
}

func promptLine(reader *bufio.Reader, w io.Writer, label, defaultVal string) (string, error) {
	if defaultVal != "" {
		_, _ = fmt.Fprintf(w, "%s [%s]: ", label, defaultVal)
	} else {
		_, _ = fmt.Fprintf(w, "%s: ", label)
	}
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return defaultVal, nil
	}
	return trimmed, nil
}

func promptGithubCIInputs(stdin io.Reader, stderr io.Writer, o *githubCIOptions, repo string, labels []string) (string, []string, error) {
	if o.nonInteractive || !isInteractiveInput(stdin) {
		return repo, labels, nil
	}
	if repo != "" && len(labels) > 0 {
		return repo, labels, nil
	}
	reader := bufio.NewReader(stdin)
	if repo == "" {
		val, err := promptLine(reader, stderr, "GitHub repository (owner/repo)", "")
		if err != nil {
			return "", nil, fmt.Errorf("read repository prompt: %w", err)
		}
		repo = val
	}
	if len(labels) == 0 {
		val, err := promptLine(reader, stderr, "Runner labels (comma-separated, e.g. self-hosted,linux)", "")
		if err != nil {
			return "", nil, fmt.Errorf("read labels prompt: %w", err)
		}
		labels = splitLabelsCSV(val)
	}
	if !o.hasWebhookSecretFile {
		val, err := promptLine(reader, stderr, "Webhook secret file", o.webhookSecretFile)
		if err != nil {
			return "", nil, fmt.Errorf("read webhook secret file prompt: %w", err)
		}
		o.webhookSecretFile = val
	}
	return repo, labels, nil
}

func promptFirstJobDefaults(stdin io.Reader, stderr io.Writer, o firstJobOptions, status Status, poolID, profileID string) (string, string, error) {
	if o.nonInteractive || !isInteractiveInput(stdin) {
		return poolID, profileID, nil
	}
	if poolID != "" && profileID != "" {
		return poolID, profileID, nil
	}
	reader := bufio.NewReader(stdin)
	if poolID == "" {
		defaultPool := ""
		if len(status.Pools) > 0 {
			defaultPool = status.Pools[0].ID
		}
		val, err := promptLine(reader, stderr, "Pool ID (polp_...)", defaultPool)
		if err != nil {
			return "", "", fmt.Errorf("read pool id prompt: %w", err)
		}
		poolID = val
	}
	if profileID == "" {
		defaultProfile := ""
		if len(status.Profiles) > 0 {
			defaultProfile = status.Profiles[0].ID
		}
		val, err := promptLine(reader, stderr, "Execution profile ID (prf_...)", defaultProfile)
		if err != nil {
			return "", "", fmt.Errorf("read profile id prompt: %w", err)
		}
		profileID = val
	}
	return poolID, profileID, nil
}
