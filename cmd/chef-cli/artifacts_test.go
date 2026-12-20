package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
