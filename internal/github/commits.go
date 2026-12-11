package github

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func validCommitSHA(sha string) bool {
	if len(sha) != 40 || sha != strings.ToLower(sha) {
		return false
	}
	_, err := hex.DecodeString(sha)
	return err == nil
}

func validNonZeroCommitSHA(sha string) bool {
	return validCommitSHA(sha) && sha != strings.Repeat("0", 40)
}

// GetCommitTree resolves the exact tree SHA for one commit through the
// GitHub REST API. The response is authoritative repository metadata, not
// webhook payload input, so malformed or missing tree identity is fail-closed.
func (c *ChecksClient) GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error) {
	if !validNonZeroCommitSHA(commitSHA) {
		return "", errors.New("github commit resolver requires a non-zero lowercase 40-character commit SHA")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return "", err
	}
	var out struct {
		Commit struct {
			Tree struct {
				SHA string `json:"sha"`
			} `json:"tree"`
		} `json:"commit"`
	}
	if err := c.do(ctx, http.MethodGet, path+"/commits/"+url.PathEscape(commitSHA), nil, &out); err != nil {
		return "", err
	}
	if !validNonZeroCommitSHA(out.Commit.Tree.SHA) {
		return "", fmt.Errorf("github commit resolver returned malformed tree SHA for %s", commitSHA)
	}
	return out.Commit.Tree.SHA, nil
}

// GetRefHead resolves the current exact commit SHA for one conservative
// refs/heads or refs/tags ref through the authenticated GitHub REST API. It is
// used as admission-time freshness evidence only; execution repeats the check
// immediately before materialization because the ref can move after admission.
func (c *ChecksClient) GetRefHead(ctx context.Context, owner, repo, ref string) (string, error) {
	if !domain.ValidFreshnessRef(ref) {
		return "", errors.New("github ref resolver requires a conservative exact refs/heads or refs/tags ref")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return "", err
	}
	segments := strings.Split(strings.TrimPrefix(ref, "refs/"), "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	var out struct {
		Ref    string `json:"ref"`
		Object struct {
			SHA  string `json:"sha"`
			Type string `json:"type"`
		} `json:"object"`
	}
	if err := c.do(ctx, http.MethodGet, path+"/git/ref/"+strings.Join(segments, "/"), nil, &out); err != nil {
		return "", err
	}
	if out.Ref != ref || out.Object.Type != "commit" {
		return "", fmt.Errorf("github ref resolver returned mismatched ref/object evidence for %s", ref)
	}
	if !validNonZeroCommitSHA(out.Object.SHA) {
		return "", fmt.Errorf("github ref resolver returned malformed commit SHA for %s", ref)
	}
	return out.Object.SHA, nil
}

// GetFileContent resolves one exact file blob at one immutable commit through
// the authenticated GitHub contents API. The returned blob SHA is reported
// separately so callers can pin it to independent exact-head classification
// evidence instead of trusting path lookup alone.
func (c *ChecksClient) GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	if !validNonZeroCommitSHA(commitSHA) {
		return nil, "", errors.New("github file resolver requires a non-zero lowercase 40-character commit SHA")
	}
	if !validRepositoryFilePath(filePath) {
		return nil, "", errors.New("github file resolver requires a conservative relative file path")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return nil, "", err
	}
	segments := strings.Split(filePath, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	var out struct {
		Type     string `json:"type"`
		Path     string `json:"path"`
		SHA      string `json:"sha"`
		Size     int64  `json:"size"`
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
	}
	endpoint := path + "/contents/" + strings.Join(segments, "/") + "?ref=" + url.QueryEscape(commitSHA)
	if err := c.do(ctx, http.MethodGet, endpoint, nil, &out); err != nil {
		return nil, "", err
	}
	if out.Type != "file" || out.Path != filePath {
		return nil, "", fmt.Errorf("github file resolver returned mismatched file evidence for %s", filePath)
	}
	if !validNonZeroCommitSHA(out.SHA) {
		return nil, "", fmt.Errorf("github file resolver returned malformed blob SHA for %s", filePath)
	}
	if out.Encoding != "base64" || out.Size <= 0 {
		return nil, "", fmt.Errorf("github file resolver returned unsupported content encoding for %s", filePath)
	}
	encoded := strings.ReplaceAll(out.Content, "\n", "")
	content, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, "", fmt.Errorf("github file resolver returned malformed base64 content for %s: %w", filePath, err)
	}
	if int64(len(content)) != out.Size {
		return nil, "", fmt.Errorf("github file resolver returned size mismatch for %s", filePath)
	}
	return content, out.SHA, nil
}

func validRepositoryFilePath(path string) bool {
	if path == "" || strings.TrimSpace(path) != path || strings.HasPrefix(path, "/") || strings.ContainsAny(path, "\\\x00") {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}
