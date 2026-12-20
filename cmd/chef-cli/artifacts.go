package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

type attemptArtifactItem struct {
	Path         string `json:"path"`
	SizeBytes    int64  `json:"size_bytes"`
	ETag         string `json:"etag"`
	LastModified string `json:"last_modified"`
}

type attemptArtifactsPage struct {
	Items      []attemptArtifactItem `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
}

type artifactDownloadURL struct {
	Path      string `json:"path"`
	URL       string `json:"url"`
	ExpiresAt string `json:"expires_at"`
}

type artifactDownloadResult struct {
	AttemptID string `json:"attempt_id"`
	Path      string `json:"path"`
	Output    string `json:"output"`
	Bytes     int64  `json:"bytes"`
}

type artifactBatchDownloadResult struct {
	AttemptID string                   `json:"attempt_id"`
	Dir       string                   `json:"dir"`
	Count     int                      `json:"count"`
	Files     []artifactDownloadResult `json:"files"`
}

type artifactsListRequest struct {
	endpoint  string
	attemptID string
	cursor    string
	limit     int
	hasLimit  bool
	all       bool
}

type artifactsDownloadRequest struct {
	endpoint     string
	attemptID    string
	artifactPath string
	output       string
	dir          string
	hasOutput    bool
	hasDir       bool
}

func artifactsUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli artifacts list <attempt-id> [--cursor <cursor>] [--limit <n>] [--all] [--endpoint <url>]
  chef-cli artifacts download <attempt-id> --path <artifact-path> [--output <file>] [--endpoint <url>]
  chef-cli artifacts download <attempt-id> [--dir <directory>] [--endpoint <url>]
`)
}

func artifactsFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--limit", "--path", "--output", "--dir":
		return true
	default:
		return false
	}
}

func extractArtifactsAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && artifactsFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if arg == "list" || arg == "download" {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func artifactsCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		artifactsUsage(stderr)
		return fmt.Errorf("artifacts requires a subcommand: list or download")
	}
	if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		artifactsUsage(stdout)
		return nil
	}
	action, rest, ok := extractArtifactsAction(args)
	if !ok {
		artifactsUsage(stderr)
		return fmt.Errorf("unknown artifacts subcommand %q (want list or download)", args[0])
	}
	switch action {
	case "list":
		return artifactsListCmd(ctx, rest, stdout, stderr)
	case "download":
		return artifactsDownloadCmd(ctx, rest, stdout, stderr)
	default:
		artifactsUsage(stderr)
		return fmt.Errorf("unknown artifacts subcommand %q", action)
	}
}

func parseArtifactsListRequest(args []string, stderr io.Writer) (artifactsListRequest, error) {
	var zero artifactsListRequest
	fs := pflag.NewFlagSet("artifacts list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "continuation cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of artifacts per page")
	all := fs.Bool("all", false, "follow next_cursor pagination and return all artifacts")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("artifacts list requires exactly one attempt id")
	}
	attID, err := resourceID(fs.Arg(0), "artifacts attempt id")
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	hasLimit := fs.Changed("limit")
	if hasLimit && *limit < 1 {
		return zero, fmt.Errorf("--limit must be positive")
	}
	return artifactsListRequest{
		endpoint:  ep,
		attemptID: attID,
		cursor:    strings.TrimSpace(*cursor),
		limit:     *limit,
		hasLimit:  hasLimit,
		all:       *all,
	}, nil
}

func attemptArtifactsPath(attemptID, cursor string, limit int, hasLimit bool) string {
	path := "/v1/telemetry/attempts/" + attemptID + "/artifacts"
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if hasLimit {
		q.Set("limit", strconv.Itoa(limit))
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return path
}

func attemptArtifactDownloadPath(attemptID, artifactPath string) string {
	q := url.Values{}
	q.Set("path", artifactPath)
	return "/v1/telemetry/attempts/" + attemptID + "/artifacts/download?" + q.Encode()
}

func fetchAttemptArtifactsPage(ctx context.Context, endpoint, attemptID, cursor string, limit int, hasLimit bool) (attemptArtifactsPage, error) {
	path := attemptArtifactsPath(attemptID, cursor, limit, hasLimit)
	body, err := getJSONBody(ctx, endpoint, path)
	if err != nil {
		return attemptArtifactsPage{}, err
	}
	var page attemptArtifactsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return attemptArtifactsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func fetchAllAttemptArtifacts(ctx context.Context, endpoint, attemptID, startCursor string, limit int, hasLimit bool) ([]attemptArtifactItem, error) {
	cursor := startCursor
	items := make([]attemptArtifactItem, 0)
	seen := make(map[string]struct{})
	for {
		page, err := fetchAttemptArtifactsPage(ctx, endpoint, attemptID, cursor, limit, hasLimit)
		if err != nil {
			return nil, err
		}
		items = append(items, page.Items...)
		if page.NextCursor == "" {
			return items, nil
		}
		if _, dup := seen[page.NextCursor]; dup {
			return nil, fmt.Errorf("artifacts pagination cursor repeated: %q", page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
}

func artifactsListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseArtifactsListRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if !req.all {
		return getPath(ctx, req.endpoint, attemptArtifactsPath(req.attemptID, req.cursor, req.limit, req.hasLimit), stdout)
	}
	items, err := fetchAllAttemptArtifacts(ctx, req.endpoint, req.attemptID, req.cursor, req.limit, req.hasLimit)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(attemptArtifactsPage{Items: items})
	if err != nil {
		return err
	}
	return writeBody(stdout, raw)
}

func parseArtifactsDownloadRequest(args []string, stderr io.Writer) (artifactsDownloadRequest, error) {
	var zero artifactsDownloadRequest
	fs := pflag.NewFlagSet("artifacts download", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	artifactPath := fs.String("path", "", "relative artifact path to download (omit to download all attempt artifacts)")
	output := fs.String("output", "", "destination file path for single-artifact download")
	dir := fs.String("dir", ".", "destination directory when downloading without --output")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("artifacts download requires exactly one attempt id")
	}
	attID, err := resourceID(fs.Arg(0), "artifacts attempt id")
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	req := artifactsDownloadRequest{
		endpoint:     ep,
		attemptID:    attID,
		artifactPath: *artifactPath,
		output:       *output,
		dir:          *dir,
		hasOutput:    fs.Changed("output"),
		hasDir:       fs.Changed("dir"),
	}
	if err := validateArtifactsDownloadRequest(req); err != nil {
		return zero, err
	}
	return req, nil
}

func validateArtifactsDownloadRequest(req artifactsDownloadRequest) error {
	if req.hasOutput && req.hasDir {
		return fmt.Errorf("--output and --dir cannot be used together")
	}
	if req.hasOutput && req.artifactPath == "" {
		return fmt.Errorf("--output requires --path")
	}
	if req.artifactPath != "" {
		if err := validateRelativeArtifactPath(req.artifactPath); err != nil {
			return err
		}
	}
	if req.hasOutput && (strings.TrimSpace(req.output) == "" || strings.IndexByte(req.output, 0) >= 0) {
		return fmt.Errorf("invalid --output path")
	}
	if strings.TrimSpace(req.dir) == "" || strings.IndexByte(req.dir, 0) >= 0 {
		return fmt.Errorf("invalid --dir path")
	}
	return nil
}

func hasUnsafeControlBytes(s string) error {
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("artifact path %q contains a NUL byte", s)
	}
	for i := range len(s) {
		if c := s[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("artifact path contains control character 0x%02x", c)
		}
	}
	return nil
}

func hasWindowsDrivePrefix(s string) bool {
	if len(s) < 2 || s[1] != ':' {
		return false
	}
	return (s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')
}

// validateRelativeArtifactPath enforces strict client-side path safety on
// relative artifact paths before any local filesystem path is constructed.
func validateRelativeArtifactPath(rel string) error {
	if rel == "" {
		return fmt.Errorf("artifact path is empty")
	}
	if err := hasUnsafeControlBytes(rel); err != nil {
		return err
	}
	if strings.HasPrefix(rel, "/") || strings.Contains(rel, "\\") || filepath.IsAbs(rel) {
		return fmt.Errorf("artifact path %q must be a relative slash-separated path", rel)
	}
	if hasWindowsDrivePrefix(rel) {
		return fmt.Errorf("artifact path %q must not contain a drive prefix", rel)
	}
	for _, seg := range strings.Split(rel, "/") {
		switch seg {
		case "":
			return fmt.Errorf("artifact path %q contains an empty segment", rel)
		case ".", "..":
			return fmt.Errorf("artifact path %q contains traversal segment %q", rel, seg)
		}
	}
	return nil
}

func ensureNoSymlinkEscape(absBase, baseDir, relArtifactPath string) error {
	if _, err := os.Lstat(absBase); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("inspect output dir %q: %w", baseDir, err)
	}
	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		return fmt.Errorf("resolve output dir %q: %w", baseDir, err)
	}
	cur := absBase
	deepestExisting := ""
	for _, seg := range strings.Split(relArtifactPath, "/") {
		cur = filepath.Join(cur, seg)
		fi, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			return fmt.Errorf("inspect destination path %q: %w", cur, err)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("artifact path %q traverses symlink %q inside destination directory %q", relArtifactPath, cur, baseDir)
		}
		deepestExisting = cur
	}
	if deepestExisting != "" {
		realExisting, err := filepath.EvalSymlinks(deepestExisting)
		if err != nil {
			return fmt.Errorf("resolve destination path %q: %w", deepestExisting, err)
		}
		relReal, err := filepath.Rel(realBase, realExisting)
		if err != nil || relReal == ".." || strings.HasPrefix(relReal, ".."+string(filepath.Separator)) {
			return fmt.Errorf("artifact path %q escapes destination directory %q via symlink", relArtifactPath, baseDir)
		}
	}
	return nil
}

func safeDestinationUnderDir(baseDir, relArtifactPath string) (string, error) {
	if err := validateRelativeArtifactPath(relArtifactPath); err != nil {
		return "", err
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", fmt.Errorf("resolve output dir: %w", err)
	}
	target := filepath.Join(absBase, filepath.FromSlash(relArtifactPath))
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return "", fmt.Errorf("resolve target path: %w", err)
	}
	relCheck, err := filepath.Rel(absBase, absTarget)
	if err != nil || relCheck == "." || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("artifact path %q escapes destination directory %q", relArtifactPath, baseDir)
	}
	if err := ensureNoSymlinkEscape(absBase, baseDir, relArtifactPath); err != nil {
		return "", err
	}
	return absTarget, nil
}

func fetchPresignedDownload(ctx context.Context, endpoint, attemptID, artifactPath string) (artifactDownloadURL, error) {
	path := attemptArtifactDownloadPath(attemptID, artifactPath)
	body, err := getJSONBody(ctx, endpoint, path)
	if err != nil {
		return artifactDownloadURL{}, err
	}
	var dl artifactDownloadURL
	if err := json.Unmarshal(body, &dl); err != nil {
		return artifactDownloadURL{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	u, err := url.Parse(strings.TrimSpace(dl.URL))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return artifactDownloadURL{}, fmt.Errorf("invalid presigned download URL returned by telemetry API")
	}
	return dl, nil
}

func streamPresignedObjectToFile(ctx context.Context, rawURL, destPath string) (int64, error) {
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return 0, fmt.Errorf("init download client: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("build artifact download request: %w", err)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("download artifact: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return 0, fmt.Errorf("download artifact failed: %s", res.Status)
	}
	parent := filepath.Dir(destPath)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return 0, fmt.Errorf("create output directory %q: %w", parent, err)
	}
	tmp, err := os.CreateTemp(parent, ".chef-artifact-*")
	if err != nil {
		return 0, fmt.Errorf("create temp file in %q: %w", parent, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	written, copyErr := io.Copy(tmp, res.Body)
	closeErr := tmp.Close()
	if copyErr != nil {
		return 0, fmt.Errorf("write artifact %q: %w", destPath, copyErr)
	}
	if closeErr != nil {
		return 0, fmt.Errorf("close artifact %q: %w", destPath, closeErr)
	}
	if err := os.Rename(tmpName, destPath); err != nil {
		return 0, fmt.Errorf("move artifact to %q: %w", destPath, err)
	}
	cleanup = false
	return written, nil
}

func artifactsDownloadCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseArtifactsDownloadRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if req.artifactPath != "" {
		dest := req.output
		if !req.hasOutput {
			dest, err = safeDestinationUnderDir(req.dir, req.artifactPath)
			if err != nil {
				return err
			}
		}
		dl, err := fetchPresignedDownload(ctx, req.endpoint, req.attemptID, req.artifactPath)
		if err != nil {
			return err
		}
		n, err := streamPresignedObjectToFile(ctx, dl.URL, dest)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(artifactDownloadResult{
			AttemptID: req.attemptID,
			Path:      req.artifactPath,
			Output:    dest,
			Bytes:     n,
		})
		if err != nil {
			return err
		}
		return writeBody(stdout, raw)
	}

	items, err := fetchAllAttemptArtifacts(ctx, req.endpoint, req.attemptID, "", 0, false)
	if err != nil {
		return err
	}
	files := make([]artifactDownloadResult, 0, len(items))
	for _, item := range items {
		dest, err := safeDestinationUnderDir(req.dir, item.Path)
		if err != nil {
			return err
		}
		dl, err := fetchPresignedDownload(ctx, req.endpoint, req.attemptID, item.Path)
		if err != nil {
			return err
		}
		n, err := streamPresignedObjectToFile(ctx, dl.URL, dest)
		if err != nil {
			return err
		}
		files = append(files, artifactDownloadResult{
			AttemptID: req.attemptID,
			Path:      item.Path,
			Output:    dest,
			Bytes:     n,
		})
	}
	raw, err := json.Marshal(artifactBatchDownloadResult{
		AttemptID: req.attemptID,
		Dir:       req.dir,
		Count:     len(files),
		Files:     files,
	})
	if err != nil {
		return err
	}
	return writeBody(stdout, raw)
}
