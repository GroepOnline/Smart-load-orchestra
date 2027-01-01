package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func setFastArtifactRetryInterval(t *testing.T) {
	t.Helper()
	prev := artifactRetryBaseInterval
	artifactRetryBaseInterval = time.Millisecond
	t.Cleanup(func() {
		artifactRetryBaseInterval = prev
	})
}

func TestArtifactsListAndPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected method %s", r.Method)
		}
		if r.URL.Path != "/v1/telemetry/attempts/att_1/artifacts" {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("cursor") {
		case "":
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items:      []attemptArtifactItem{{ArtifactPath: "bin/app", JobID: "job_1", TenantID: "t1", TrustTier: "trusted", RecordedAt: "2026-12-20T00:00:00Z"}},
				NextCursor: "bin/app",
			})
		case "bin/app":
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items: []attemptArtifactItem{{ArtifactPath: "reports/junit.xml", JobID: "job_1", TenantID: "t1", TrustTier: "trusted", RecordedAt: "2026-12-20T00:00:01Z"}},
			})
		default:
			http.Error(w, "bad cursor", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	if err := run([]string{"artifacts", "list", "att_1", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list failed: %v", err)
	}
	var page1 attemptArtifactsPage
	if err := json.Unmarshal(stdout.Bytes(), &page1); err != nil || len(page1.Items) != 1 || page1.NextCursor != "bin/app" {
		t.Fatalf("unexpected page1: %s (err=%v)", stdout.String(), err)
	}

	stdout.Reset()
	if err := run([]string{"artifacts", "list", "att_1", "--all", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list --all failed: %v", err)
	}
	var allPage attemptArtifactsPage
	if err := json.Unmarshal(stdout.Bytes(), &allPage); err != nil || len(allPage.Items) != 2 {
		t.Fatalf("unexpected allPage: %s (err=%v)", stdout.String(), err)
	}
}

func TestArtifactsDownloadSingleAndAll(t *testing.T) {
	t.Setenv(envAuthToken, "chef-secret-token")

	var storageAuthHeader, storageUA string
	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		storageAuthHeader = r.Header.Get("Authorization")
		storageUA = r.Header.Get("User-Agent")
		switch r.URL.Path {
		case "/trusted/t1/reports/junit.xml":
			_, _ = w.Write([]byte("<testsuite/>"))
		case "/trusted/t1/bin/app":
			_, _ = w.Write([]byte("binary-data"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer storageSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer chef-secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_1/artifacts":
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items: []attemptArtifactItem{
					{ArtifactPath: "bin/app", JobID: "job_1", TenantID: "t1", TrustTier: "trusted", RecordedAt: "2026-12-20T00:00:00Z"},
					{ArtifactPath: "reports/junit.xml", JobID: "job_1", TenantID: "t1", TrustTier: "trusted", RecordedAt: "2026-12-20T00:00:01Z"},
				},
			})
		case "/v1/telemetry/attempts/att_1/artifacts/download":
			p := r.URL.Query().Get("path")
			_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
				ArtifactPath: p,
				URL:          storageSrv.URL + "/trusted/t1/" + p + "?X-Amz-Signature=sig",
				ExpiresAt:    "2026-12-20T00:05:00Z",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	// Single file download with explicit --path and --output file.
	singleOut := filepath.Join(t.TempDir(), "junit.xml")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"artifacts", "download", "att_1", "--path", "reports/junit.xml", "--output", singleOut, "--endpoint", apiSrv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("single download failed: %v", err)
	}
	got, err := os.ReadFile(singleOut)
	if err != nil || string(got) != "<testsuite/>" {
		t.Fatalf("single file content=%q err=%v", string(got), err)
	}
	if storageAuthHeader != "" {
		t.Fatalf("control bearer token leaked to object storage: %q", storageAuthHeader)
	}
	if !strings.HasPrefix(storageUA, "chefgroep-exec-cli/") {
		t.Fatalf("storage User-Agent=%q, want chefgroep-exec-cli/...", storageUA)
	}

	// All artifacts download into directory.
	allDir := filepath.Join(t.TempDir(), "artifacts")
	stdout.Reset()
	if err := run([]string{"artifacts", "download", "att_1", "--output", allDir, "--endpoint", apiSrv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("all download failed: %v", err)
	}
	for rel, want := range map[string]string{
		"bin/app":           "binary-data",
		"reports/junit.xml": "<testsuite/>",
	} {
		data, err := os.ReadFile(filepath.Join(allDir, filepath.FromSlash(rel)))
		if err != nil || string(data) != want {
			t.Fatalf("artifact %s=%q err=%v, want %q", rel, string(data), err, want)
		}
	}

	// Object storage 404 produces clear not-found error.
	stdout.Reset()
	err = run([]string{"artifacts", "download", "att_1", "--path", "reports/aborted.xml", "--output", filepath.Join(t.TempDir(), "aborted.xml"), "--endpoint", apiSrv.URL}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "not found") || !strings.Contains(err.Error(), "404") {
		t.Fatalf("aborted upload err=%v, want clear 404 not-found error", err)
	}
}

func TestArtifactsDownloadRejectsUnsafePaths(t *testing.T) {
	for _, bad := range []string{"", "/etc/passwd", "../secret.txt", "a/../b", "a/./b", "a//b", "a\\b", "bad\x00name"} {
		if err := validateSafeArtifactPath(bad); err == nil {
			t.Fatalf("expected unsafe path %q to be rejected", bad)
		}
	}

	// Malicious server returning a traversal path in list must fail before creating files.
	outDir := filepath.Join(t.TempDir(), "out")
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
			Items: []attemptArtifactItem{{ArtifactPath: "../../escape.txt"}},
		})
	}))
	defer apiSrv.Close()

	var stdout, stderr bytes.Buffer
	err := artifactsDownloadCmd(context.Background(), []string{"att_1", "--output", outDir, "--endpoint", apiSrv.URL}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "unsafe segment") {
		t.Fatalf("traversal server response err=%v, want unsafe segment error", err)
	}
	if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
		t.Fatalf("output directory should not have been created on rejected path")
	}

	// Symlinked parent component under output directory must be rejected before writing outside.
	outsideDir := t.TempDir()
	symlinkBase := t.TempDir()
	if err := os.Symlink(outsideDir, filepath.Join(symlinkBase, "reports")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	if _, err := safeArtifactDestPath(symlinkBase, "reports/junit.xml"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("symlinked parent err=%v, want symlink rejection", err)
	}
}

func TestArtifactsListCursorCycleGuardAndTransientRetry(t *testing.T) {
	setFastArtifactRetryInterval(t)

	// 1. Non-empty --cursor seeded in cycle guard prevents refetching the starting page.
	var cycleHits atomic.Int32
	cycleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cycleHits.Add(1)
		_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
			Items:      []attemptArtifactItem{{ArtifactPath: "bin/app"}},
			NextCursor: "c1",
		})
	}))
	defer cycleSrv.Close()

	var stdout, stderr bytes.Buffer
	if err := run([]string{"artifacts", "list", "att_1", "--cursor", "c1", "--all", "--endpoint", cycleSrv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list --cursor c1 --all failed: %v", err)
	}
	if got := cycleHits.Load(); got != 1 {
		t.Fatalf("cursor cycle guard made %d requests, want 1", got)
	}

	// 2. Pagination retries transient 429, 503, and transport drop.
	var page1Calls, page2Calls atomic.Int32
	retrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("cursor") {
		case "":
			switch page1Calls.Add(1) {
			case 1:
				http.Error(w, "rate limited", http.StatusTooManyRequests)
			case 2:
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			default:
				_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
					Items:      []attemptArtifactItem{{ArtifactPath: "bin/app"}},
					NextCursor: "p2",
				})
			}
		case "p2":
			if page2Calls.Add(1) == 1 {
				if hj, ok := w.(http.Hijacker); ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
						return
					}
				}
				http.Error(w, "bad gateway", http.StatusBadGateway)
				return
			}
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items: []attemptArtifactItem{{ArtifactPath: "reports/junit.xml"}},
			})
		default:
			http.Error(w, "bad cursor", http.StatusBadRequest)
		}
	}))
	defer retrySrv.Close()

	stdout.Reset()
	if err := run([]string{"artifacts", "list", "att_1", "--all", "--endpoint", retrySrv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list --all retry failed: %v", err)
	}
	var allPage attemptArtifactsPage
	if err := json.Unmarshal(stdout.Bytes(), &allPage); err != nil || len(allPage.Items) != 2 {
		t.Fatalf("unexpected retry allPage: %s (err=%v)", stdout.String(), err)
	}
	if page1Calls.Load() != 3 || page2Calls.Load() != 2 {
		t.Fatalf("page1Calls=%d page2Calls=%d, want 3 and 2", page1Calls.Load(), page2Calls.Load())
	}
}

func TestArtifactsDownloadTrailingSlashNonexistentDir(t *testing.T) {
	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("<testsuite/>"))
	}))
	defer storageSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("path")
		_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
			ArtifactPath: p,
			URL:          storageSrv.URL + "/" + p + "?X-Amz-Signature=sig",
			ExpiresAt:    "2026-12-20T00:05:00Z",
		})
	}))
	defer apiSrv.Close()

	outDirWithSlash := filepath.Join(t.TempDir(), "out") + "/"
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"artifacts", "download", "att_1",
		"--path", "reports/junit.xml",
		"--output", outDirWithSlash,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("single download with trailing slash failed: %v", err)
	}
	wantDest := filepath.Join(strings.TrimSuffix(outDirWithSlash, "/"), "reports", "junit.xml")
	data, err := os.ReadFile(wantDest)
	if err != nil || string(data) != "<testsuite/>" {
		t.Fatalf("expected file at %q with <testsuite/>, got data=%q err=%v", wantDest, string(data), err)
	}
	// Happy-path JSON preserves existing shape without empty checkpoint fields.
	raw := stdout.String()
	for _, omitted := range []string{`"failed"`, `"canceled"`, `"remaining_paths"`} {
		if strings.Contains(raw, omitted) {
			t.Fatalf("happy-path JSON should omit %s: %s", omitted, raw)
		}
	}
}

func TestArtifactsDownloadBatchCheckpointOnFailureAndRedaction(t *testing.T) {
	setFastArtifactRetryInterval(t)

	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/a.txt" {
			_, _ = w.Write([]byte("alpha"))
			return
		}
		http.NotFound(w, r)
	}))
	defer storageSrv.Close()

	deadStorage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadStorageURL := deadStorage.URL
	deadStorage.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_1/artifacts":
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items: []attemptArtifactItem{
					{ArtifactPath: "a.txt"},
					{ArtifactPath: "b.txt"},
					{ArtifactPath: "c.txt"},
				},
			})
		case "/v1/telemetry/attempts/att_1/artifacts/download":
			p := r.URL.Query().Get("path")
			target := storageSrv.URL + "/" + p + "?X-Amz-Credential=AKIASECRET&X-Amz-Signature=supersecretsig"
			if p == "b.txt" {
				target = deadStorageURL + "/b.txt?X-Amz-Credential=AKIASECRET&X-Amz-Signature=supersecretsig"
			}
			_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
				ArtifactPath: p,
				URL:          target,
				ExpiresAt:    "2026-12-20T00:05:00Z",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	outDir := filepath.Join(t.TempDir(), "batch-out")
	var stdout, stderr bytes.Buffer
	err := artifactsDownloadCmd(context.Background(), []string{"att_1", "--output", outDir, "--endpoint", apiSrv.URL}, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected batch download error when second item fails")
	}

	// Verify signed query parameters never appear in error, stderr, or JSON stdout.
	combined := err.Error() + "\n" + stderr.String() + "\n" + stdout.String()
	for _, secret := range []string{"X-Amz-Signature", "X-Amz-Credential", "AKIASECRET", "supersecretsig"} {
		if strings.Contains(combined, secret) {
			t.Fatalf("leaked presigned query parameter %q in output:\n%s", secret, combined)
		}
	}

	var report artifactDownloadReport
	if decErr := json.Unmarshal(stdout.Bytes(), &report); decErr != nil {
		t.Fatalf("stdout is not valid JSON checkpoint report: %v\nstdout=%s", decErr, stdout.String())
	}
	if report.AttemptID != "att_1" {
		t.Fatalf("attempt_id=%q, want att_1", report.AttemptID)
	}
	if len(report.Items) != 1 || report.Items[0].ArtifactPath != "a.txt" {
		t.Fatalf("items=%+v, want [a.txt]", report.Items)
	}
	if len(report.Failed) != 1 || report.Failed[0].ArtifactPath != "b.txt" || report.Failed[0].Error == "" {
		t.Fatalf("failed=%+v, want [b.txt with error]", report.Failed)
	}
	if report.Canceled {
		t.Fatalf("canceled=true, want false")
	}
	if !slices.Equal(report.RemainingPaths, []string{"c.txt"}) {
		t.Fatalf("remaining_paths=%v, want [c.txt]", report.RemainingPaths)
	}
	data, readErr := os.ReadFile(filepath.Join(outDir, "a.txt"))
	if readErr != nil || string(data) != "alpha" {
		t.Fatalf("expected committed a.txt, got %q err=%v", string(data), readErr)
	}
}

func TestArtifactsDownloadBatchCheckpointOnCancel(t *testing.T) {
	// 1. Cancel while fetching the second artifact's download URL.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/a.txt" {
			_, _ = w.Write([]byte("alpha"))
			return
		}
		http.NotFound(w, r)
	}))
	defer storageSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_1/artifacts":
			_ = json.NewEncoder(w).Encode(attemptArtifactsPage{
				Items: []attemptArtifactItem{
					{ArtifactPath: "a.txt"},
					{ArtifactPath: "b.txt"},
					{ArtifactPath: "c.txt"},
				},
			})
		case "/v1/telemetry/attempts/att_1/artifacts/download":
			p := r.URL.Query().Get("path")
			if p == "b.txt" {
				cancel()
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
				ArtifactPath: p,
				URL:          storageSrv.URL + "/" + p + "?X-Amz-Signature=sig",
				ExpiresAt:    "2026-12-20T00:05:00Z",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	outDir := filepath.Join(t.TempDir(), "cancel-out")
	var stdout, stderr bytes.Buffer
	err := artifactsDownloadCmd(ctx, []string{"att_1", "--output", outDir, "--endpoint", apiSrv.URL}, &stdout, &stderr)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled error, got %v", err)
	}
	var report artifactDownloadReport
	if decErr := json.Unmarshal(stdout.Bytes(), &report); decErr != nil {
		t.Fatalf("stdout is not valid JSON checkpoint report: %v\nstdout=%s", decErr, stdout.String())
	}
	if !report.Canceled {
		t.Fatalf("canceled=false, want true: %+v", report)
	}
	if len(report.Items) != 1 || report.Items[0].ArtifactPath != "a.txt" {
		t.Fatalf("items=%+v, want [a.txt]", report.Items)
	}
	if len(report.Failed) != 1 || report.Failed[0].ArtifactPath != "b.txt" {
		t.Fatalf("failed=%+v, want [b.txt]", report.Failed)
	}
	if !slices.Equal(report.RemainingPaths, []string{"c.txt"}) {
		t.Fatalf("remaining_paths=%v, want [c.txt]", report.RemainingPaths)
	}

	// 2. Cancel between items (right after item 1 completes) marks remaining items without failed entries.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	ctrl := artifactBatchDownloadController{
		req: artifactsDownloadRequest{endpoint: "http://example.invalid", attemptID: "att_1"},
		fetchURLFn: func(_ context.Context, _, _, artifactPath string) (artifactDownloadDoc, error) {
			return artifactDownloadDoc{ArtifactPath: artifactPath, URL: "https://storage.invalid/" + artifactPath}, nil
		},
		downloadFn: func(_ context.Context, _ *http.Client, artifactPath, _, _ string) (int64, error) {
			if artifactPath == "a.txt" {
				cancel2()
			}
			return 5, nil
		},
	}
	items := []attemptArtifactItem{{ArtifactPath: "a.txt"}, {ArtifactPath: "b.txt"}, {ArtifactPath: "c.txt"}}
	dests := []string{"/tmp/a.txt", "/tmp/b.txt", "/tmp/c.txt"}
	report2, err2 := ctrl.run(ctx2, items, dests)
	if !errors.Is(err2, context.Canceled) {
		t.Fatalf("between-items cancel err=%v, want context.Canceled", err2)
	}
	if !report2.Canceled || len(report2.Items) != 1 || len(report2.Failed) != 0 || !slices.Equal(report2.RemainingPaths, []string{"b.txt", "c.txt"}) {
		t.Fatalf("unexpected between-items cancel report: %+v", report2)
	}
}

func TestArtifactsDownloadTransientRetriesAndClientReuse(t *testing.T) {
	setFastArtifactRetryInterval(t)

	var urlLookupCalls, storageCalls atomic.Int32
	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch storageCalls.Add(1) {
		case 1:
			http.Error(w, "slow down", http.StatusTooManyRequests)
		case 2:
			http.Error(w, "storage down", http.StatusServiceUnavailable)
		case 3:
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "gateway", http.StatusBadGateway)
		default:
			_, _ = w.Write([]byte("recovered-bytes"))
		}
	}))
	defer storageSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_1/artifacts/download":
			switch urlLookupCalls.Add(1) {
			case 1:
				http.Error(w, "rate limited", http.StatusTooManyRequests)
			case 2:
				http.Error(w, "unavailable", http.StatusInternalServerError)
			default:
				p := r.URL.Query().Get("path")
				_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
					ArtifactPath: p,
					URL:          storageSrv.URL + "/" + p + "?X-Amz-Signature=sig",
					ExpiresAt:    "2026-12-20T00:05:00Z",
				})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	dest := filepath.Join(t.TempDir(), "recovered.txt")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"artifacts", "download", "att_1", "--path", "logs/out.txt", "--output", dest, "--endpoint", apiSrv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("download with transient retries failed: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != "recovered-bytes" {
		t.Fatalf("recovered file=%q err=%v", string(got), err)
	}
	if urlLookupCalls.Load() != 3 || storageCalls.Load() != 4 {
		t.Fatalf("urlLookupCalls=%d storageCalls=%d, want 3 and 4", urlLookupCalls.Load(), storageCalls.Load())
	}

	// Verify batch controller reuses one *http.Client across all items.
	var seenClients []*http.Client
	ctrl := artifactBatchDownloadController{
		req: artifactsDownloadRequest{endpoint: "http://example.invalid", attemptID: "att_1"},
		fetchURLFn: func(_ context.Context, _, _, artifactPath string) (artifactDownloadDoc, error) {
			return artifactDownloadDoc{ArtifactPath: artifactPath, URL: "https://storage.invalid/" + artifactPath}, nil
		},
		downloadFn: func(_ context.Context, client *http.Client, _, _, _ string) (int64, error) {
			seenClients = append(seenClients, client)
			return 5, nil
		},
	}
	items := []attemptArtifactItem{{ArtifactPath: "a.txt"}, {ArtifactPath: "b.txt"}, {ArtifactPath: "c.txt"}}
	dests := []string{"/tmp/a.txt", "/tmp/b.txt", "/tmp/c.txt"}
	report, err := ctrl.run(context.Background(), items, dests)
	if err != nil {
		t.Fatalf("controller.run failed: %v", err)
	}
	if len(report.Items) != 3 || len(seenClients) != 3 {
		t.Fatalf("items=%d seenClients=%d, want 3", len(report.Items), len(seenClients))
	}
	if seenClients[0] == nil || seenClients[0] != seenClients[1] || seenClients[1] != seenClients[2] {
		t.Fatalf("expected single reused *http.Client across batch, got %p %p %p", seenClients[0], seenClients[1], seenClients[2])
	}
}

func TestArtifactsHelpAfterLeadingFlags(t *testing.T) {
	isolateEnv(t)
	for _, args := range [][]string{
		{"artifacts", "--help"},
		{"artifacts", "-h"},
		{"artifacts", "help"},
		{"artifacts", "--endpoint", "https://telemetry.example", "--help"},
		{"artifacts", "--endpoint=https://telemetry.example", "-h"},
	} {
		out, _, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("%v returned error: %v", args, err)
		}
		if !strings.Contains(out, "chef-cli artifacts list") {
			t.Fatalf("%v missing artifacts usage: %q", args, out)
		}
	}

	// Subcommand --help still reaches pflag instead of printing top-level usage.
	_, errOut, err := runCLI(t, []string{"artifacts", "--endpoint", "https://telemetry.example", "list", "--help"}, "")
	if err != nil {
		t.Fatalf("artifacts list --help returned error: %v", err)
	}
	if !strings.Contains(errOut, "--cursor") {
		t.Fatalf("artifacts list --help missing subcommand flag help: %q", errOut)
	}
}
