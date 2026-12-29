package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

var (
	artifactRetryBaseInterval = minLogPollInterval
	urlInErrorPattern         = regexp.MustCompile(`https?://[^\s"'<>]+`)
)

type failedArtifactSummary struct {
	ArtifactPath string `json:"artifact_path"`
	OutputPath   string `json:"output_path,omitempty"`
	Error        string `json:"error"`
}

type artifactBatchDownloadController struct {
	req        artifactsDownloadRequest
	client     *httpclient.Client
	fetchURLFn func(ctx context.Context, endpoint, attemptID, artifactPath string) (artifactDownloadDoc, error)
	downloadFn func(ctx context.Context, client *httpclient.Client, artifactPath, rawURL, destPath string) (int64, error)
}

func collectRemainingArtifactPaths(items []attemptArtifactItem) []string {
	if len(items) == 0 {
		return nil
	}
	paths := make([]string, 0, len(items))
	for _, item := range items {
		paths = append(paths, item.ArtifactPath)
	}
	return paths
}

func (c artifactBatchDownloadController) run(ctx context.Context, items []attemptArtifactItem, dests []string) (artifactDownloadReport, error) {
	report := artifactDownloadReport{
		AttemptID: c.req.attemptID,
		Items:     make([]downloadedArtifactSummary, 0, len(items)),
	}
	fetchURL := c.fetchURLFn
	if fetchURL == nil {
		fetchURL = func(ctx context.Context, endpoint, attemptID, artifactPath string) (artifactDownloadDoc, error) {
			return fetchArtifactDownloadURL(ctx, endpoint, c.req.controlFallback, attemptID, artifactPath)
		}
	}
	download := c.downloadFn
	if download == nil {
		download = downloadPresignedFile
	}
	client := c.client
	if client == nil {
		var err error
		client, err = httpclient.New("cli", cliVersion())
		if err != nil {
			report.RemainingPaths = collectRemainingArtifactPaths(items)
			return report, fmt.Errorf("init http client: %w", err)
		}
	}
	for i, item := range items {
		if ctxErr := ctx.Err(); ctxErr != nil {
			report.Canceled = true
			report.RemainingPaths = collectRemainingArtifactPaths(items[i:])
			return report, fmt.Errorf("artifact download canceled after %d of %d items: %w", len(report.Items), len(items), ctxErr)
		}
		n, err := c.downloadOne(ctx, client, fetchURL, download, item.ArtifactPath, dests[i])
		if err != nil {
			return c.handleItemError(ctx, report, items, dests, i, err)
		}
		report.Items = append(report.Items, downloadedArtifactSummary{
			ArtifactPath: item.ArtifactPath,
			OutputPath:   dests[i],
			Bytes:        n,
		})
		if ctxErr := ctx.Err(); ctxErr != nil {
			report.Canceled = true
			report.RemainingPaths = collectRemainingArtifactPaths(items[i+1:])
			return report, fmt.Errorf("artifact download canceled after %d of %d items: %w", len(report.Items), len(items), ctxErr)
		}
	}
	return report, nil
}

func (c artifactBatchDownloadController) downloadOne(
	ctx context.Context,
	client *httpclient.Client,
	fetchURL func(ctx context.Context, endpoint, attemptID, artifactPath string) (artifactDownloadDoc, error),
	download func(ctx context.Context, client *httpclient.Client, artifactPath, rawURL, destPath string) (int64, error),
	artifactPath, destPath string,
) (int64, error) {
	doc, err := fetchURL(ctx, c.req.endpoint, c.req.attemptID, artifactPath)
	if err != nil {
		return 0, err
	}
	return download(ctx, client, artifactPath, doc.URL, destPath)
}

func (c artifactBatchDownloadController) handleItemError(
	ctx context.Context,
	report artifactDownloadReport,
	items []attemptArtifactItem,
	dests []string,
	idx int,
	itemErr error,
) (artifactDownloadReport, error) {
	item := items[idx]
	report.Failed = append(report.Failed, failedArtifactSummary{
		ArtifactPath: item.ArtifactPath,
		OutputPath:   dests[idx],
		Error:        itemErr.Error(),
	})
	report.RemainingPaths = collectRemainingArtifactPaths(items[idx+1:])
	if cancelErr := batchCancelCause(ctx, itemErr); cancelErr != nil {
		report.Canceled = true
		return report, fmt.Errorf("artifact download canceled after %d of %d items: %w", len(report.Items), len(items), cancelErr)
	}
	return report, fmt.Errorf("artifact download failed on %q after %d of %d items: %w", item.ArtifactPath, len(report.Items), len(items), itemErr)
}

func executeArtifactBatchDownload(ctx context.Context, req artifactsDownloadRequest, items []attemptArtifactItem, dests []string, stdout io.Writer) error {
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return fmt.Errorf("init http client: %w", err)
	}
	controller := artifactBatchDownloadController{
		req:    req,
		client: client,
	}
	report, runErr := controller.run(ctx, items, dests)
	if err := writeJSONLine(stdout, report); err != nil {
		return err
	}
	return runErr
}

func redactPresignedURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		if idx := strings.IndexAny(rawURL, "?#"); idx >= 0 {
			return rawURL[:idx]
		}
		return rawURL
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func stripURLQueriesInString(rawURL, text string) string {
	out := text
	if rawURL != "" {
		out = strings.ReplaceAll(out, rawURL, redactPresignedURL(rawURL))
	}
	out = urlInErrorPattern.ReplaceAllStringFunc(out, redactPresignedURL)
	return redactCredential(out)
}

func sanitizePresignedTransportError(artifactPath, rawURL string, err error) error {
	var msg string
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		safeURL := redactPresignedURL(urlErr.URL)
		causeText := ""
		if urlErr.Err != nil {
			causeText = stripURLQueriesInString(rawURL, urlErr.Err.Error())
		}
		msg = fmt.Sprintf("download artifact %q failed: %s %q: %s", artifactPath, urlErr.Op, safeURL, causeText)
	} else {
		msg = fmt.Sprintf("download artifact %q failed: %s", artifactPath, stripURLQueriesInString(rawURL, err.Error()))
	}
	return &transportError{
		msg:   msg,
		cause: sanitizedTransportCause(err),
	}
}

type trackingReader struct {
	r       io.Reader
	readErr error
}

func (tr *trackingReader) Read(p []byte) (int, error) {
	n, err := tr.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		tr.readErr = err
	}
	return n, err
}

func downloadPresignedFile(ctx context.Context, client *httpclient.Client, artifactPath, rawURL, destPath string) (int64, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return 0, fmt.Errorf("invalid presigned download URL for %q", artifactPath)
	}
	if client == nil {
		client, err = httpclient.New("cli", cliVersion())
		if err != nil {
			return 0, fmt.Errorf("init http client: %w", err)
		}
	}
	return callWithFollowRetry(ctx, artifactRetryBaseInterval, func() (int64, error) {
		return downloadPresignedFileOnce(ctx, client, artifactPath, rawURL, destPath)
	})
}

func downloadPresignedFileOnce(ctx context.Context, client *httpclient.Client, artifactPath, rawURL, destPath string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("build artifact download request for %q: %s", artifactPath, stripURLQueriesInString(rawURL, err.Error()))
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, sanitizePresignedTransportError(artifactPath, rawURL, err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == http.StatusNotFound {
		return 0, &httpStatusError{
			statusCode: http.StatusNotFound,
			msg:        fmt.Sprintf("artifact %q not found in object storage (HTTP 404)", artifactPath),
		}
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return 0, &httpStatusError{
			statusCode: res.StatusCode,
			msg:        fmt.Sprintf("download artifact %q failed: object storage returned %s", artifactPath, res.Status),
		}
	}
	tr := &trackingReader{r: res.Body}
	n, err := writeStreamAtomically(destPath, tr)
	if err != nil {
		if tr.readErr != nil {
			return 0, sanitizePresignedTransportError(artifactPath, rawURL, tr.readErr)
		}
		return 0, err
	}
	return n, nil
}
