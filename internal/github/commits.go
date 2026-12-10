package github

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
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
