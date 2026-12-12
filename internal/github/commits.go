package github

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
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

// GetCommitParents resolves the immutable parent commit SHA list for one
// commit through the authenticated GitHub REST API. The list is authoritative
// commit-object evidence; callers use it to bind a pull_request merge commit
// to exact base and candidate parents instead of trusting payload metadata.
func (c *ChecksClient) GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error) {
	if !validNonZeroCommitSHA(commitSHA) {
		return nil, errors.New("github commit resolver requires a non-zero lowercase 40-character commit SHA")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return nil, err
	}
	var out struct {
		Parents []struct {
			SHA string `json:"sha"`
		} `json:"parents"`
	}
	if err := c.do(ctx, http.MethodGet, path+"/commits/"+url.PathEscape(commitSHA), nil, &out); err != nil {
		return nil, err
	}
	parents := make([]string, 0, len(out.Parents))
	for _, parent := range out.Parents {
		if !validNonZeroCommitSHA(parent.SHA) {
			return nil, fmt.Errorf("github commit resolver returned malformed parent SHA for %s", commitSHA)
		}
		parents = append(parents, parent.SHA)
	}
	return parents, nil
}

// GetRepositoryIdentity resolves immutable positive repository identity and
// visibility through the authenticated GitHub REST API. The full_name and
// visibility/private invariant are validated because repository names can be
// renamed or recreated while positive ids remain the immutable identity.
func (c *ChecksClient) GetRepositoryIdentity(ctx context.Context, owner, repo string) (int64, string, error) {
	path, err := repoPath(owner, repo)
	if err != nil {
		return 0, "", err
	}
	var out struct {
		ID         int64  `json:"id"`
		Name       string `json:"name"`
		FullName   string `json:"full_name"`
		Visibility string `json:"visibility"`
		Private    bool   `json:"private"`
	}
	if err := c.do(ctx, http.MethodGet, path, nil, &out); err != nil {
		return 0, "", err
	}
	if out.ID <= 0 {
		return 0, "", fmt.Errorf("github repository resolver returned non-positive repository id for %s/%s", owner, repo)
	}
	if out.Name != repo || out.FullName != owner+"/"+repo {
		return 0, "", fmt.Errorf("github repository resolver returned mismatched repository identity for %s/%s", owner, repo)
	}
	switch out.Visibility {
	case "public", "private", "internal":
	default:
		return 0, "", fmt.Errorf("github repository resolver returned invalid visibility for %s/%s", owner, repo)
	}
	if (out.Visibility == "public") == out.Private {
		return 0, "", fmt.Errorf("github repository resolver returned inconsistent visibility/private evidence for %s/%s", owner, repo)
	}
	return out.ID, out.Visibility, nil
}

// GetRefHead resolves the current exact commit SHA for one conservative
// execution ref through the authenticated GitHub REST API. It is used as
// admission-time freshness evidence only; execution repeats the check
// immediately before materialization because the ref can move after admission.
func (c *ChecksClient) GetRefHead(ctx context.Context, owner, repo, ref string) (string, error) {
	if !domain.ValidExecutionFreshnessRef(ref) {
		return "", errors.New("github ref resolver requires a conservative exact branch, tag, pull merge or merge-queue ref")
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

type commitFileEvidence struct {
	Filename         string `json:"filename"`
	Status           string `json:"status"`
	PreviousFilename string `json:"previous_filename"`
}

func validatedCommitFiles(raw []commitFileEvidence, evidenceKind string) ([]string, error) {
	files := make([]string, 0, len(raw))
	seen := map[string]bool{}
	for _, item := range raw {
		switch item.Status {
		case "added", "removed", "modified":
		default:
			return nil, fmt.Errorf("%s returned unsupported file status %q", evidenceKind, item.Status)
		}
		if item.PreviousFilename != "" {
			return nil, fmt.Errorf("%s returned unsupported rename/copy file evidence", evidenceKind)
		}
		if !validRepositoryFilePath(item.Filename) {
			return nil, fmt.Errorf("%s returned malformed file path evidence", evidenceKind)
		}
		if seen[item.Filename] {
			return nil, fmt.Errorf("%s returned duplicate file path evidence", evidenceKind)
		}
		seen[item.Filename] = true
		files = append(files, item.Filename)
	}
	return files, nil
}

// ListPullRequestFiles resolves the current authenticated changed-file path
// set for one pull request through bounded pagination. Unsupported file shapes fail
// closed because silently dropping them could invert a paths-filter decision.
func (c *ChecksClient) ListPullRequestFiles(ctx context.Context, owner, repo string, pullNumber int) ([]string, error) {
	if pullNumber <= 0 {
		return nil, errors.New("github pull request file resolver requires a positive pull request number")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return nil, err
	}
	base := fmt.Sprintf("%s/pulls/%d/files", path, pullNumber)
	files := make([]string, 0, 100)
	for page := 1; page <= 10; page++ {
		query := url.Values{}
		query.Set("per_page", "100")
		query.Set("page", strconv.Itoa(page))
		var out []commitFileEvidence
		if err := c.do(ctx, http.MethodGet, base+"?"+query.Encode(), nil, &out); err != nil {
			return nil, err
		}
		if len(out) > 100 {
			return nil, errors.New("github pull request file resolver returned an unbounded page")
		}
		pageFiles, err := validatedCommitFiles(out, "github pull request file resolver")
		if err != nil {
			return nil, err
		}
		for _, file := range pageFiles {
			for _, existing := range files {
				if existing == file {
					return nil, errors.New("github pull request file resolver repeated file evidence across pages")
				}
			}
			files = append(files, file)
		}
		if len(out) < 100 {
			return files, nil
		}
	}
	return nil, errors.New("github pull request file resolver exceeded the bounded evidence scan")
}

// CompareCommitFiles resolves the exact changed-file path set and compare
// relationship for one before/base and after/head commit pair. GitHub compare
// evidence is only accepted when the response is non-truncated and the
// relationship is not inverted; malformed or behind-only shapes are fail-closed evidence.
func (c *ChecksClient) CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error) {
	if !validNonZeroCommitSHA(beforeSHA) || !validNonZeroCommitSHA(afterSHA) {
		return nil, "", errors.New("github compare file resolver requires non-zero lowercase 40-character commit SHAs")
	}
	path, err := repoPath(owner, repo)
	if err != nil {
		return nil, "", err
	}
	endpoint := path + "/compare/" + url.PathEscape(beforeSHA) + "..." + url.PathEscape(afterSHA)
	var out struct {
		Status string               `json:"status"`
		Files  []commitFileEvidence `json:"files"`
	}
	if err := c.do(ctx, http.MethodGet, endpoint, nil, &out); err != nil {
		return nil, "", err
	}
	if out.Status != "ahead" && out.Status != "identical" && out.Status != "diverged" {
		return nil, "", fmt.Errorf("github compare file resolver returned unsupported diff status %q", out.Status)
	}
	if len(out.Files) >= 300 {
		return nil, "", errors.New("github compare file resolver returned possibly truncated file evidence")
	}
	files, err := validatedCommitFiles(out.Files, "github compare file resolver")
	if err != nil {
		return nil, "", err
	}
	return files, out.Status, nil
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
