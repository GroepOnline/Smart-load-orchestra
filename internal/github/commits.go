package github

import (
	"context"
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
