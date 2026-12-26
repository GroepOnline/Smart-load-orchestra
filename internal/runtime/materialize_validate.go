package runtime

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

func validateGitCAFile(path, remoteBase string) error {
	if path == "" {
		return nil
	}
	for _, r := range path {
		if r < 32 || r == 127 {
			return errors.New("runtime: git CA file contains a control character")
		}
	}
	if !filepath.IsAbs(path) {
		return errors.New("runtime: git CA file must be an absolute path")
	}
	if !strings.HasPrefix(strings.ToLower(remoteBase), "https://") {
		return errors.New("runtime: git CA file requires an https remote base")
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("runtime: stat git CA file: %w", err)
	}
	if info.IsDir() {
		return errors.New("runtime: git CA file must be a file")
	}
	return nil
}

func validateRemoteBase(raw string) error {
	if raw == "" {
		return errors.New("runtime: git remote base is required")
	}
	if strings.ContainsAny(raw, " \t\r\n\x00") {
		return errors.New("runtime: git remote base contains whitespace or a control character")
	}
	if strings.Contains(raw, "://") {
		return validateRemoteBaseURL(raw)
	}
	if !filepath.IsAbs(raw) {
		return errors.New("runtime: local git remote base must be an absolute path")
	}
	return nil
}

func validateRemoteBaseURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || (parsed.Scheme != "file" && parsed.Host == "") {
		return errors.New("runtime: git remote base is not a valid URL")
	}
	if parsed.Scheme != "https" && parsed.Scheme != "file" {
		return errors.New("runtime: git remote base must use https, file, or an absolute local path")
	}
	if parsed.Scheme == "file" && parsed.Host != "" && parsed.Host != "localhost" {
		return errors.New("runtime: file git remote base must be local")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("runtime: git remote base must not carry credentials, query, or fragment")
	}
	return nil
}

func validExactSHA(sha string) bool {
	if len(sha) != 40 {
		return false
	}
	for _, r := range sha {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validRepoSlug(repo string) bool {
	parts := strings.Split(repo, "/")
	return len(parts) == 2 && validRepoSlugPart(parts[0]) && validRepoSlugPart(parts[1])
}

func validRepoSlugPart(part string) bool {
	if part == "" || part == "." || part == ".." || len(part) > 100 {
		return false
	}
	for _, r := range part {
		if !validRepoSlugRune(r) {
			return false
		}
	}
	return true
}

func validRepoSlugRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
}

func (m *ExactRepoMaterializer) remote(repo string) (string, error) {
	if !validRepoSlug(repo) {
		return "", fmt.Errorf("runtime: invalid repository slug %q", repo)
	}
	return strings.TrimSuffix(m.remoteBase, "/") + "/" + repo, nil
}

func workspacePrefix(attemptID string) string {
	var b strings.Builder
	for _, r := range attemptID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "attempt-"
	}
	return b.String() + "-"
}
