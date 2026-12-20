package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArtifactsListSingleAndAllPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts" {
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("cursor") == "" {
			_, _ = w.Write([]byte(`{"items":[{"path":"dist/app.tar.gz","size_bytes":1024,"etag":"e1","last_modified":"2026-12-20T12:00:00Z"}],"next_cursor":"c2"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[{"path":"reports/junit.xml","size_bytes":256,"etag":"e2","last_modified":"2026-12-20T12:01:00Z"}]}`))
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	if err := run([]string{"artifacts", "list", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", srv.URL, "--limit", "1"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list: %v", err)
	}
	var page attemptArtifactsPage
	if err := json.Unmarshal(stdout.Bytes(), &page); err != nil {
		t.Fatalf("decode page: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Path != "dist/app.tar.gz" || page.NextCursor != "c2" {
		t.Fatalf("unexpected page: %+v", page)
	}

	stdout.Reset()
	if err := run([]string{"artifacts", "list", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", srv.URL, "--all"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("artifacts list --all: %v", err)
	}
	var all attemptArtifactsPage
	if err := json.Unmarshal(stdout.Bytes(), &all); err != nil {
		t.Fatalf("decode all: %v", err)
	}
	if len(all.Items) != 2 || all.Items[1].Path != "reports/junit.xml" || all.NextCursor != "" {
		t.Fatalf("unexpected all page: %+v", all)
	}
}

func TestArtifactsDownloadSingleAndDoesNotLeakAuthToS3(t *testing.T) {
	t.Setenv(envAuthToken, "super-secret-control-token")

	var s3GotAuth string
	var s3GotUA string
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3GotAuth = r.Header.Get("Authorization")
		s3GotUA = r.Header.Get("User-Agent")
		_, _ = w.Write([]byte("binary-payload-123"))
	}))
	defer s3Srv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer super-secret-control-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/download" &&
			r.URL.Query().Get("path") == "dist/app.tar.gz" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(artifactDownloadURL{
				Path:      "dist/app.tar.gz",
				URL:       s3Srv.URL + "/bucket/untrusted/t1/attempts/att_01/dist/app.tar.gz?X-Amz-Security-Token=sts",
				ExpiresAt: "2026-12-20T12:05:00Z",
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	outPath := filepath.Join(t.TempDir(), "nested", "app.tar.gz")
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"--path", "dist/app.tar.gz",
		"--output", outPath,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("artifacts download: %v", err)
	}
	if s3GotAuth != "" {
		t.Fatalf("control-plane Authorization header leaked to presigned S3 URL: %q", s3GotAuth)
	}
	if !strings.HasPrefix(s3GotUA, "chefgroep-exec-cli/") {
		t.Fatalf("unexpected S3 download User-Agent: %q", s3GotUA)
	}
	gotBytes, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read downloaded file: %v", err)
	}
	if string(gotBytes) != "binary-payload-123" {
		t.Fatalf("downloaded bytes = %q, want binary-payload-123", string(gotBytes))
	}
}

func TestArtifactsDownloadRejectsUnsafePaths(t *testing.T) {
	for _, bad := range []string{
		"../escape.txt",
		"dist/../../escape.txt",
		"/etc/passwd",
		"a\\b.txt",
		"dist/app\x00.bin",
		"dist/./app.bin",
		"dist//app.bin",
		"C:secret.txt",
	} {
		t.Run(bad, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run([]string{
				"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				"--path", bad,
				"--endpoint", "http://127.0.0.1:1",
			}, nil, &stdout, &stderr)
			if err == nil {
				t.Fatalf("expected path safety error for %q", bad)
			}
		})
	}

	// Server-supplied malicious path in batch download must also be rejected before writing.
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[{"path":"../pwned.txt","size_bytes":4,"etag":"e1","last_modified":"2026-12-20T12:00:00Z"}]}`))
	}))
	defer apiSrv.Close()

	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"--dir", dir,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "traversal") {
		t.Fatalf("expected traversal rejection for server-supplied path, got err=%v", err)
	}
}

func TestArtifactsDownloadAllIntoDirectoryAndUsage(t *testing.T) {
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/dist/a.txt"):
			_, _ = w.Write([]byte("alpha"))
		case strings.HasSuffix(r.URL.Path, "/reports/b.txt"):
			_, _ = w.Write([]byte("beta"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer s3Srv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts":
			_, _ = w.Write([]byte(`{"items":[{"path":"dist/a.txt","size_bytes":5,"etag":"e1","last_modified":"2026-12-20T12:00:00Z"},{"path":"reports/b.txt","size_bytes":4,"etag":"e2","last_modified":"2026-12-20T12:01:00Z"}]}`))
		case "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/download":
			p := r.URL.Query().Get("path")
			_ = json.NewEncoder(w).Encode(artifactDownloadURL{
				Path:      p,
				URL:       s3Srv.URL + "/bucket/" + p,
				ExpiresAt: "2026-12-20T12:05:00Z",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiSrv.Close()

	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"--dir", dir,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err != nil {
		t.Fatalf("artifacts download --dir: %v", err)
	}
	var report artifactBatchDownloadResult
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Count != 2 {
		t.Fatalf("downloaded count = %d, want 2", report.Count)
	}
	aBytes, err := os.ReadFile(filepath.Join(dir, "dist", "a.txt"))
	if err != nil || string(aBytes) != "alpha" {
		t.Fatalf("dist/a.txt = %q err=%v", string(aBytes), err)
	}
	bBytes, err := os.ReadFile(filepath.Join(dir, "reports", "b.txt"))
	if err != nil || string(bBytes) != "beta" {
		t.Fatalf("reports/b.txt = %q err=%v", string(bBytes), err)
	}

	// Usage and invalid flag combinations.
	stdout.Reset()
	if err := run([]string{"artifacts", "--help"}, nil, &stdout, &stderr); err != nil || !strings.Contains(stdout.String(), "artifacts download") {
		t.Fatalf("artifacts --help err=%v out=%q", err, stdout.String())
	}
	if err := run([]string{"artifacts"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for missing artifacts subcommand")
	}
	if err := run([]string{"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--output", "/tmp/x", "--endpoint", apiSrv.URL}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for --output without --path")
	}
	if err := run([]string{"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--path", "a.txt", "--output", "/tmp/x", "--dir", dir, "--endpoint", apiSrv.URL}, nil, &stdout, &stderr); err == nil {
		t.Fatal("expected error for --output combined with --dir")
	}
}

func TestArtifactsDownloadRejectsSymlinkEscape(t *testing.T) {
	outDir := t.TempDir()
	outsideDir := t.TempDir()
	if err := os.Symlink(outsideDir, filepath.Join(outDir, "reports")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	if _, err := safeDestinationUnderDir(outDir, "reports/authorized_keys"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink rejection from safeDestinationUnderDir, got err=%v", err)
	}

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("should-never-be-written"))
	}))
	defer s3Srv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts":
			_, _ = w.Write([]byte(`{"items":[{"path":"reports/authorized_keys","size_bytes":23,"etag":"e1","last_modified":"2026-12-20T12:00:00Z"}]}`))
		case "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/download":
			_ = json.NewEncoder(w).Encode(artifactDownloadURL{
				Path:      r.URL.Query().Get("path"),
				URL:       s3Srv.URL + "/bucket/reports/authorized_keys",
				ExpiresAt: "2026-12-20T12:05:00Z",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiSrv.Close()

	// Batch download into --dir must reject symlinked parent before writing outside.
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"--dir", outDir,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink rejection in batch download, got err=%v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(outsideDir, "authorized_keys")); !os.IsNotExist(statErr) {
		t.Fatalf("file was created outside destination directory via symlink: statErr=%v", statErr)
	}

	// Single-artifact download into --dir must also reject symlinked parent.
	err = run([]string{
		"artifacts", "download", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"--path", "reports/authorized_keys",
		"--dir", outDir,
		"--endpoint", apiSrv.URL,
	}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink rejection in single download, got err=%v", err)
	}

	// A symlinked baseDir itself remains allowed when no component beneath it is a symlink.
	linkParent := t.TempDir()
	realBase := filepath.Join(linkParent, "real")
	if err := os.MkdirAll(realBase, 0o755); err != nil {
		t.Fatalf("mkdir realBase: %v", err)
	}
	linkBase := filepath.Join(linkParent, "link")
	if err := os.Symlink(realBase, linkBase); err != nil {
		t.Fatalf("symlink base: %v", err)
	}
	if dest, err := safeDestinationUnderDir(linkBase, "dist/ok.txt"); err != nil || !strings.HasSuffix(dest, filepath.Join("dist", "ok.txt")) {
		t.Fatalf("symlinked baseDir should allow normal relative paths: dest=%q err=%v", dest, err)
	}
}
