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
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

type attemptArtifactItem struct {
	ArtifactPath string `json:"artifact_path"`
	StorageKey   string `json:"storage_key"`
	JobID        string `json:"job_id"`
	TenantID     string `json:"tenant_id"`
	TrustTier    string `json:"trust_tier"`
	RecordedAt   string `json:"recorded_at"`
}

type attemptArtifactsPage struct {
	Items      []attemptArtifactItem `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
}

type artifactDownloadDoc struct {
	ArtifactPath string `json:"artifact_path"`
	URL          string `json:"url"`
	ExpiresAt    string `json:"expires_at"`
}

type downloadedArtifactSummary struct {
	ArtifactPath string `json:"artifact_path"`
	OutputPath   string `json:"output_path"`
	Bytes        int64  `json:"bytes"`
}

type artifactDownloadReport struct {
	AttemptID string                      `json:"attempt_id"`
	Items     []downloadedArtifactSummary `json:"items"`
}

type artifactsListRequest struct {
	endpoint  string
	attemptID string
	jobID     string
	cursor    string
	all       bool
}

type artifactsDownloadRequest struct {
	endpoint     string
	attemptID    string
	jobID        string
	artifactPath string
	output       string
}

func artifactsUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli artifacts list (<attemptId> | --job <jobId>) [--cursor <cursor>] [--all] [--endpoint <url>]
  chef-cli artifacts download (<attemptId> | --job <jobId>) [--path <artifactPath>] [--output <path>] [--endpoint <url>]
`)
}

func artifactsFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--job", "--cursor", "--path", "--output":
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
	if len(args) > 0 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help") {
		artifactsUsage(stdout)
		return nil
	}
	action, remaining, ok := extractArtifactsAction(args)
	if !ok {
		artifactsUsage(stderr)
		return fmt.Errorf("artifacts requires a subcommand (list or download)")
	}
	if action == "list" {
		return artifactsListCmd(ctx, remaining, stdout, stderr)
	}
	return artifactsDownloadCmd(ctx, remaining, stdout, stderr)
}

func parseArtifactsListRequest(args []string, stderr io.Writer) (artifactsListRequest, error) {
	var zero artifactsListRequest
	fs := pflag.NewFlagSet("artifacts list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	jobIDFlag := fs.String("job", "", "resolve artifacts for the latest attempt of this job ID (cannot be combined with positional attempt ID)")
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	all := fs.Bool("all", false, "follow next_cursor to fetch all artifact pages")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	attID, jobID, err := parseAttemptOrJobTarget(fs, *jobIDFlag, "artifacts list", "attempt id")
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return artifactsListRequest{
		endpoint:  ep,
		attemptID: attID,
		jobID:     jobID,
		cursor:    strings.TrimSpace(*cursor),
		all:       *all,
	}, nil
}

func attemptArtifactsPath(attemptID, cursor string) string {
	path := "/v1/telemetry/attempts/" + attemptID + "/artifacts"
	if cursor != "" {
		q := url.Values{}
		q.Set("cursor", cursor)
		path += "?" + q.Encode()
	}
	return path
}

func attemptArtifactDownloadPath(attemptID, artifactPath string) string {
	q := url.Values{}
	q.Set("path", artifactPath)
	return "/v1/telemetry/attempts/" + attemptID + "/artifacts/download?" + q.Encode()
}

func fetchAttemptArtifactsPage(ctx context.Context, endpoint, attemptID, cursor string) (attemptArtifactsPage, error) {
	path := attemptArtifactsPath(attemptID, cursor)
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

func fetchAllAttemptArtifacts(ctx context.Context, endpoint, attemptID, startCursor string) ([]attemptArtifactItem, error) {
	allItems := make([]attemptArtifactItem, 0)
	cursor := startCursor
	seen := map[string]bool{}
	for {
		page, err := fetchAttemptArtifactsPage(ctx, endpoint, attemptID, cursor)
		if err != nil {
			return nil, err
		}
		allItems = append(allItems, page.Items...)
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return allItems, nil
}

func artifactsListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseArtifactsListRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	req.attemptID, err = resolveTargetAttemptID(ctx, req.endpoint, req.attemptID, req.jobID)
	if err != nil {
		return err
	}
	if !req.all {
		return getPath(ctx, req.endpoint, attemptArtifactsPath(req.attemptID, req.cursor), stdout)
	}
	items, err := fetchAllAttemptArtifacts(ctx, req.endpoint, req.attemptID, req.cursor)
	if err != nil {
		return err
	}
	return writeJSONLine(stdout, attemptArtifactsPage{Items: items})
}

func parseArtifactsDownloadRequest(args []string, stderr io.Writer) (artifactsDownloadRequest, error) {
	var zero artifactsDownloadRequest
	fs := pflag.NewFlagSet("artifacts download", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	jobIDFlag := fs.String("job", "", "resolve artifacts for the latest attempt of this job ID (cannot be combined with positional attempt ID)")
	artifactPath := fs.String("path", "", "relative artifact path to download (omit to download all attempt artifacts)")
	output := fs.String("output", "", "destination file path (with --path) or output directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	attID, jobID, err := parseAttemptOrJobTarget(fs, *jobIDFlag, "artifacts download", "attempt id")
	if err != nil {
		return zero, err
	}
	if fs.Changed("path") {
		if err := validateSafeArtifactPath(*artifactPath); err != nil {
			return zero, fmt.Errorf("invalid --path: %w", err)
		}
	}
	if strings.IndexByte(*output, 0) >= 0 {
		return zero, fmt.Errorf("invalid --output: path contains NUL byte")
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return artifactsDownloadRequest{
		endpoint:     ep,
		attemptID:    attID,
		jobID:        jobID,
		artifactPath: *artifactPath,
		output:       *output,
	}, nil
}

func validateSafeArtifactPath(artifactPath string) error {
	if artifactPath == "" {
		return fmt.Errorf("artifact path is empty")
	}
	if strings.IndexByte(artifactPath, 0) >= 0 {
		return fmt.Errorf("artifact path contains NUL byte")
	}
	if strings.Contains(artifactPath, "\\") {
		return fmt.Errorf("artifact path must not contain backslashes")
	}
	if strings.HasPrefix(artifactPath, "/") || filepath.IsAbs(artifactPath) {
		return fmt.Errorf("artifact path must be relative: %q", artifactPath)
	}
	for _, seg := range strings.Split(artifactPath, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("artifact path contains unsafe segment %q", seg)
		}
	}
	return nil
}

func rejectSymlinkComponents(baseDir, artifactPath string) error {
	cur := baseDir
	for _, seg := range strings.Split(artifactPath, "/") {
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect destination %q: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("artifact path %q traverses symlink %q", artifactPath, cur)
		}
	}
	return nil
}

func safeArtifactDestPath(baseDir, artifactPath string) (string, error) {
	if err := validateSafeArtifactPath(artifactPath); err != nil {
		return "", err
	}
	cleanBase := filepath.Clean(baseDir)
	target := filepath.Join(cleanBase, filepath.FromSlash(artifactPath))
	rel, err := filepath.Rel(cleanBase, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("artifact path %q escapes output directory", artifactPath)
	}
	if err := rejectSymlinkComponents(cleanBase, artifactPath); err != nil {
		return "", err
	}
	return target, nil
}

func resolveSingleDownloadDest(output, artifactPath string) (string, error) {
	if err := validateSafeArtifactPath(artifactPath); err != nil {
		return "", err
	}
	if output == "" {
		return safeArtifactDestPath(".", artifactPath)
	}
	if info, err := os.Stat(output); err == nil && info.IsDir() {
		return safeArtifactDestPath(output, artifactPath)
	}
	return filepath.Clean(output), nil
}

func fetchArtifactDownloadURL(ctx context.Context, endpoint, attemptID, artifactPath string) (artifactDownloadDoc, error) {
	path := attemptArtifactDownloadPath(attemptID, artifactPath)
	body, err := getJSONBody(ctx, endpoint, path)
	if err != nil {
		return artifactDownloadDoc{}, err
	}
	var doc artifactDownloadDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return artifactDownloadDoc{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	if strings.TrimSpace(doc.URL) == "" {
		return artifactDownloadDoc{}, fmt.Errorf("download response for %q missing url", artifactPath)
	}
	return doc, nil
}

func downloadPresignedFile(ctx context.Context, artifactPath, rawURL, destPath string) (int64, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return 0, fmt.Errorf("invalid presigned download URL for %q", artifactPath)
	}
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return 0, fmt.Errorf("init http client: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("build artifact download request for %q: %w", artifactPath, err)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("download artifact %q failed: %w", artifactPath, err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == http.StatusNotFound {
		return 0, fmt.Errorf("artifact %q not found in object storage (HTTP 404)", artifactPath)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return 0, fmt.Errorf("download artifact %q failed: object storage returned %s", artifactPath, res.Status)
	}
	return writeStreamAtomically(destPath, res.Body)
}

func writeStreamAtomically(destPath string, src io.Reader) (int64, error) {
	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return 0, fmt.Errorf("create output directory %q: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".chef-artifact-*")
	if err != nil {
		return 0, fmt.Errorf("create temp file in %q: %w", dir, err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	n, err := io.Copy(tmp, src)
	if err != nil {
		cleanup()
		return 0, fmt.Errorf("write artifact %q: %w", destPath, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return 0, fmt.Errorf("close artifact %q: %w", destPath, err)
	}
	if err := os.Rename(tmpName, destPath); err != nil {
		_ = os.Remove(tmpName)
		return 0, fmt.Errorf("commit artifact %q: %w", destPath, err)
	}
	return n, nil
}

func artifactsDownloadCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseArtifactsDownloadRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	req.attemptID, err = resolveTargetAttemptID(ctx, req.endpoint, req.attemptID, req.jobID)
	if err != nil {
		return err
	}
	if req.artifactPath != "" {
		dest, err := resolveSingleDownloadDest(req.output, req.artifactPath)
		if err != nil {
			return err
		}
		doc, err := fetchArtifactDownloadURL(ctx, req.endpoint, req.attemptID, req.artifactPath)
		if err != nil {
			return err
		}
		n, err := downloadPresignedFile(ctx, req.artifactPath, doc.URL, dest)
		if err != nil {
			return err
		}
		return writeJSONLine(stdout, artifactDownloadReport{
			AttemptID: req.attemptID,
			Items:     []downloadedArtifactSummary{{ArtifactPath: req.artifactPath, OutputPath: dest, Bytes: n}},
		})
	}
	return downloadAllAttemptArtifacts(ctx, req, stdout)
}

func downloadAllAttemptArtifacts(ctx context.Context, req artifactsDownloadRequest, stdout io.Writer) error {
	outDir := req.output
	if outDir == "" {
		outDir = "."
	}
	items, err := fetchAllAttemptArtifacts(ctx, req.endpoint, req.attemptID, "")
	if err != nil {
		return err
	}
	dests := make([]string, len(items))
	for i, item := range items {
		dest, err := safeArtifactDestPath(outDir, item.ArtifactPath)
		if err != nil {
			return err
		}
		dests[i] = dest
	}
	report := artifactDownloadReport{
		AttemptID: req.attemptID,
		Items:     make([]downloadedArtifactSummary, 0, len(items)),
	}
	for i, item := range items {
		doc, err := fetchArtifactDownloadURL(ctx, req.endpoint, req.attemptID, item.ArtifactPath)
		if err != nil {
			return err
		}
		n, err := downloadPresignedFile(ctx, item.ArtifactPath, doc.URL, dests[i])
		if err != nil {
			return err
		}
		report.Items = append(report.Items, downloadedArtifactSummary{
			ArtifactPath: item.ArtifactPath,
			OutputPath:   dests[i],
			Bytes:        n,
		})
	}
	return writeJSONLine(stdout, report)
}
