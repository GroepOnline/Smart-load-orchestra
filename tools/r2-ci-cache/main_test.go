package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func newMockR2Server(t *testing.T) (*httptest.Server, *sync.Mutex, map[string][]byte, map[string]int) {
	t.Helper()
	var mu sync.Mutex
	objects := map[string][]byte{}
	counts := map[string]int{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		counts[r.Method+" "+r.URL.Path]++

		switch r.Method {
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			objects[r.URL.Path] = data
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			if _, ok := objects[r.URL.Path]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &mu, objects, counts
}

func setR2Env(t *testing.T, endpoint, bucket, ak, sk string) {
	t.Helper()
	t.Setenv("R2_CI_CACHE_ENDPOINT", endpoint)
	t.Setenv("R2_CI_CACHE_BUCKET", bucket)
	t.Setenv("R2_CI_CACHE_ACCESS_KEY_ID", ak)
	t.Setenv("R2_CI_CACHE_SECRET_ACCESS_KEY", sk)
}

func TestCLIUsageAndUnconfiguredOptIn(t *testing.T) {
	var out, errBuf bytes.Buffer
	if rc := run(nil, &out, &errBuf); rc != 2 {
		t.Fatalf("empty args rc=%d, want 2", rc)
	}
	out.Reset()
	errBuf.Reset()
	if rc := run([]string{"--help"}, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "restore-cache") {
		t.Fatalf("--help rc=%d out=%q", rc, out.String())
	}
	out.Reset()
	errBuf.Reset()
	if rc := run([]string{"bogus"}, &out, &errBuf); rc != 2 {
		t.Fatalf("bogus subcommand rc=%d, want 2", rc)
	}

	setR2Env(t, "", "", "", "")
	for _, args := range [][]string{
		{"restore-cache", "--key", "k.tar.gz", "--dir", t.TempDir()},
		{"save-cache", "--key", "k.tar.gz", "--dir", t.TempDir()},
		{"upload-artifact", "--key", "artifacts/sha/coverage.xml", "--file", "coverage.xml"},
	} {
		out.Reset()
		errBuf.Reset()
		if rc := run(args, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "R2 not configured") {
			t.Fatalf("unconfigured %v: rc=%d out=%q err=%q", args[0], rc, out.String(), errBuf.String())
		}
	}
}

func TestSaveAndRestoreCacheRoundtripWithReadOnlyModFiles(t *testing.T) {
	srv, mu, objects, counts := newMockR2Server(t)
	setR2Env(t, srv.URL, "chefgroep-ci-cache", "ak-test", "sk-secret-do-not-leak")

	srcDir := t.TempDir()
	nestedDir := filepath.Join(srcDir, "pkg", "mod", "example.com@v1.0.0")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	roFile := filepath.Join(nestedDir, "go.mod")
	if err := os.WriteFile(roFile, []byte("module example.com\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("go.mod", filepath.Join(nestedDir, "go.mod.link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(nestedDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(nestedDir, 0o755)
		_ = os.Chmod(roFile, 0o644)
	})

	var out, errBuf bytes.Buffer
	saveArgs := []string{
		"save-cache",
		"--prefix", "smart-load-orchestra/amd64/go-cache",
		"--key", "mod-go1.27.5-deadbeef.tar.gz",
		"--dir", srcDir,
		"--skip-if-exists",
		"--fail-open=false",
	}
	if rc := run(saveArgs, &out, &errBuf); rc != 0 {
		t.Fatalf("save-cache failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Second save with --skip-if-exists must skip PUT after HEAD 200.
	out.Reset()
	errBuf.Reset()
	if rc := run(saveArgs, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "already exists; skipping upload") {
		t.Fatalf("second save-cache rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}
	objPath := "/chefgroep-ci-cache/smart-load-orchestra/amd64/go-cache/mod-go1.27.5-deadbeef.tar.gz"
	mu.Lock()
	putCount := counts["PUT "+objPath]
	_, exists := objects[objPath]
	mu.Unlock()
	if !exists || putCount != 1 {
		t.Fatalf("expected exactly 1 PUT for %s, got exists=%v putCount=%d", objPath, exists, putCount)
	}

	// Restore using fallback key when primary misses.
	dstDir := t.TempDir()
	out.Reset()
	errBuf.Reset()
	restoreArgs := []string{
		"restore-cache",
		"--prefix", "smart-load-orchestra/amd64/go-cache",
		"--key", "mod-go1.27.5-missing.tar.gz",
		"--fallback-key", "mod-go1.27.5-deadbeef.tar.gz",
		"--dir", dstDir,
		"--fail-open=false",
	}
	if rc := run(restoreArgs, &out, &errBuf); rc != 0 {
		t.Fatalf("restore-cache failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "pkg", "mod", "example.com@v1.0.0", "go.mod"))
	if err != nil || string(gotBytes) != "module example.com\n" {
		t.Fatalf("restored file=%q err=%v", gotBytes, err)
	}
	linkTarget, err := os.Readlink(filepath.Join(dstDir, "pkg", "mod", "example.com@v1.0.0", "go.mod.link"))
	if err != nil || linkTarget != "go.mod" {
		t.Fatalf("restored symlink=%q err=%v", linkTarget, err)
	}
}

func TestUploadArtifactAndFailOpenBehavior(t *testing.T) {
	srv, mu, objects, _ := newMockR2Server(t)
	setR2Env(t, srv.URL, "chefgroep-ci-cache", "ak-test", "sk-secret-do-not-leak")

	artifactFile := filepath.Join(t.TempDir(), "milestone-evidence.json")
	if err := os.WriteFile(artifactFile, []byte(`{"profile":"m4"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	rc := run([]string{
		"upload-artifact",
		"--key", "smart-load-orchestra/artifacts/deadbeef/milestone-evidence.json",
		"--file", artifactFile,
		"--content-type", "application/json",
		"--fail-open=false",
	}, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("upload-artifact failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	mu.Lock()
	got := string(objects["/chefgroep-ci-cache/smart-load-orchestra/artifacts/deadbeef/milestone-evidence.json"])
	mu.Unlock()
	if got != "{\"profile\":\"m4\"}\n" {
		t.Fatalf("uploaded artifact=%q", got)
	}

	// Outage server: verify fail-open exits 0 and never logs secret values.
	failingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer failingSrv.Close()
	setR2Env(t, failingSrv.URL, "chefgroep-ci-cache", "ak-test", "sk-secret-do-not-leak")

	for _, args := range [][]string{
		{"restore-cache", "--key", "k.tar.gz", "--dir", t.TempDir()},
		{"save-cache", "--key", "k.tar.gz", "--dir", filepath.Dir(artifactFile)},
		{"upload-artifact", "--key", "artifacts/sha/file.json", "--file", artifactFile},
	} {
		out.Reset()
		errBuf.Reset()
		if rc := run(args, &out, &errBuf); rc != 0 {
			t.Fatalf("fail-open %v returned rc=%d, want 0", args[0], rc)
		}
		combined := out.String() + errBuf.String()
		if strings.Contains(combined, "sk-secret-do-not-leak") || strings.Contains(combined, "ak-test") {
			t.Fatalf("credentials leaked in output for %v: %q", args[0], combined)
		}
		if !strings.Contains(errBuf.String(), "warning (fail-open)") {
			t.Fatalf("expected fail-open warning in stderr for %v, got %q", args[0], errBuf.String())
		}
	}
}

func TestUnpackRejectsTarSlipAndUnsafeSymlink(t *testing.T) {
	t.Parallel()

	makeTarGz := func(hdr *tar.Header, body []byte) *bytes.Reader {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if len(body) > 0 {
			if _, err := tw.Write(body); err != nil {
				t.Fatal(err)
			}
		}
		_ = tw.Close()
		_ = gz.Close()
		return bytes.NewReader(buf.Bytes())
	}

	slipParent := t.TempDir()
	slipDst := filepath.Join(slipParent, "extract")
	slipArchive := makeTarGz(&tar.Header{
		Name:     "../escape.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     4,
	}, []byte("evil"))
	if _, err := unpackArchiveToDir(slipArchive, slipDst); err == nil || !strings.Contains(err.Error(), "escapes destination") {
		t.Fatalf("expected tar-slip path traversal error, got: %v", err)
	}
	if _, err := os.Stat(filepath.Join(slipParent, "escape.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tar-slip wrote escaped file: stat err=%v", err)
	}

	linkParent := t.TempDir()
	linkDst := filepath.Join(linkParent, "extract")
	badLinkArchive := makeTarGz(&tar.Header{
		Name:     "sub/link",
		Typeflag: tar.TypeSymlink,
		Linkname: "../../outside",
	}, nil)
	if _, err := unpackArchiveToDir(badLinkArchive, linkDst); err == nil || !strings.Contains(err.Error(), "escapes destination") {
		t.Fatalf("expected escaping symlink error, got: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(linkDst, "sub", "link")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("escaping symlink was created on disk: lstat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(linkParent, "outside")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("escaping symlink target exists outside destination: stat err=%v", err)
	}

	// Valid symlink pointing to extraction root (".") must succeed.
	rootLinkDst := t.TempDir()
	rootLinkArchive := makeTarGz(&tar.Header{
		Name:     "self",
		Typeflag: tar.TypeSymlink,
		Linkname: ".",
	}, nil)
	if n, err := unpackArchiveToDir(rootLinkArchive, rootLinkDst); err != nil || n != 1 {
		t.Fatalf("expected root symlink '.' to unpack cleanly, got n=%d err=%v", n, err)
	}
	if gotTarget, err := os.Readlink(filepath.Join(rootLinkDst, "self")); err != nil || gotTarget != "." {
		t.Fatalf("root symlink target=%q err=%v, want '.'", gotTarget, err)
	}

	// Chained symlink escape: a/b -> .. (resolves to dstDir), then a/b/evildir -> ..
	// (resolves to parent of dstDir), then a/b/evildir/pwned.txt writes outside dstDir.
	parentDir := t.TempDir()
	dstDir := filepath.Join(parentDir, "extract")
	var chainBuf bytes.Buffer
	gz := gzip.NewWriter(&chainBuf)
	tw := tar.NewWriter(gz)
	for _, entry := range []struct {
		hdr  tar.Header
		body []byte
	}{
		{hdr: tar.Header{Name: "a/b", Typeflag: tar.TypeSymlink, Linkname: ".."}},
		{hdr: tar.Header{Name: "a/b/evildir", Typeflag: tar.TypeSymlink, Linkname: ".."}},
		{hdr: tar.Header{Name: "a/b/evildir/pwned.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 5}, body: []byte("pwned")},
	} {
		if err := tw.WriteHeader(&entry.hdr); err != nil {
			t.Fatal(err)
		}
		if len(entry.body) > 0 {
			if _, err := tw.Write(entry.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	if _, err := unpackArchiveToDir(bytes.NewReader(chainBuf.Bytes()), dstDir); err == nil {
		t.Fatal("expected chained symlink escape to fail")
	}
	if _, err := os.Stat(filepath.Join(parentDir, "pwned.txt")); err == nil {
		t.Fatal("chained symlink escape wrote file outside destination directory")
	}

	// Decompression bomb / extraction budget enforcement.
	bombArchive := makeTarGz(&tar.Header{
		Name:     "big.bin",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     1024,
	}, bytes.Repeat([]byte("A"), 1024))
	if _, err := unpackArchiveToDirWithLimit(bombArchive, t.TempDir(), 256); err == nil {
		t.Fatal("expected archive exceeding max extracted bytes to fail")
	}
}

func TestSaveCacheEmptyMissingAndMaxBytes(t *testing.T) {
	srv, _, _, _ := newMockR2Server(t)
	setR2Env(t, srv.URL, "chefgroep-ci-cache", "ak-test", "sk-secret")

	var out, errBuf bytes.Buffer
	// Missing dir skips cleanly.
	rc := run([]string{"save-cache", "--key", "k.tar.gz", "--dir", filepath.Join(t.TempDir(), "does-not-exist"), "--fail-open=false"}, &out, &errBuf)
	if rc != 0 || !strings.Contains(out.String(), "does not exist; skipping save") {
		t.Fatalf("missing dir rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Empty dir skips cleanly.
	out.Reset()
	errBuf.Reset()
	rc = run([]string{"save-cache", "--key", "k.tar.gz", "--dir", t.TempDir(), "--fail-open=false"}, &out, &errBuf)
	if rc != 0 || !strings.Contains(out.String(), "is empty; skipping save") {
		t.Fatalf("empty dir rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Exceeding max-bytes fails when fail-open=false.
	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "data.bin"), bytes.Repeat([]byte("a"), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	rc = run([]string{"save-cache", "--key", "k.tar.gz", "--dir", nonEmpty, "--max-bytes", "10", "--fail-open=false"}, &out, &errBuf)
	if rc != 1 || !strings.Contains(errBuf.String(), "exceeds max-bytes") {
		t.Fatalf("max-bytes rc=%d err=%q", rc, errBuf.String())
	}
}

func TestArchiveSkipsDisappearedFilesAndCountsOnlyExtractedEntries(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	regPath := filepath.Join(tmpDir, "vanishing.txt")
	if err := os.WriteFile(regPath, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	regInfo, err := os.Lstat(regPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(regPath); err != nil {
		t.Fatal(err)
	}

	linkPath := filepath.Join(tmpDir, "vanishing.link")
	if err := os.Symlink("target", linkPath); err != nil {
		t.Fatal(err)
	}
	linkInfo, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(linkPath); err != nil {
		t.Fatal(err)
	}

	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	if written, err := writeEntryToTar(tw, regPath, "vanishing.txt", regInfo); err != nil || written {
		t.Fatalf("writeEntryToTar missing regular file: written=%v err=%v", written, err)
	}
	if written, err := writeEntryToTar(tw, linkPath, "vanishing.link", linkInfo); err != nil || written {
		t.Fatalf("writeEntryToTar missing symlink: written=%v err=%v", written, err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar writer close after skipped entries: %v", err)
	}

	// Unsupported tar entry types (e.g. FIFO) must not increment extracted count.
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	tw2 := tar.NewWriter(gz)
	if err := tw2.WriteHeader(&tar.Header{Name: "ignored.fifo", Typeflag: tar.TypeFifo, Mode: 0o644}); err != nil {
		t.Fatal(err)
	}
	if err := tw2.WriteHeader(&tar.Header{Name: "kept.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw2.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	_ = tw2.Close()
	_ = gz.Close()

	n, err := unpackArchiveToDir(bytes.NewReader(gzBuf.Bytes()), t.TempDir())
	if err != nil || n != 1 {
		t.Fatalf("unpackArchiveToDir count=%d err=%v, want count=1 nil", n, err)
	}
}

func TestRestoreCleansPartialExtractionAndFallsBackOnCorruptPrimary(t *testing.T) {
	srv, mu, objects, _ := newMockR2Server(t)
	setR2Env(t, srv.URL, "chefgroep-ci-cache", "ak-test", "sk-secret")

	// Save a valid fallback archive via --also-key to verify alias writing too.
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "good.txt"), []byte("healthy-cache"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	rc := run([]string{
		"save-cache",
		"--prefix", "smart-load-orchestra/amd64/go-cache",
		"--key", "build-go1.27.5-old-native.tar.gz",
		"--also-key", "build-go1.27.5-latest-native.tar.gz",
		"--dir", srcDir,
		"--fail-open=false",
	}, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("save-cache --also-key failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Plant a corrupt primary archive that writes partial.txt before failing on an escaping entry.
	var badBuf bytes.Buffer
	gz := gzip.NewWriter(&badBuf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "partial.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 7}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: "../escape.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("evil")); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	_ = gz.Close()

	mu.Lock()
	objects["/chefgroep-ci-cache/smart-load-orchestra/amd64/go-cache/build-go1.27.5-corrupt-native.tar.gz"] = badBuf.Bytes()
	mu.Unlock()

	dstDir := t.TempDir()
	out.Reset()
	errBuf.Reset()
	rc = run([]string{
		"restore-cache",
		"--prefix", "smart-load-orchestra/amd64/go-cache",
		"--key", "build-go1.27.5-corrupt-native.tar.gz",
		"--fallback-key", "build-go1.27.5-latest-native.tar.gz",
		"--dir", dstDir,
		"--fail-open=false",
	}, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("restore-cache fallback failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}
	if _, err := os.Stat(filepath.Join(dstDir, "partial.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected partial.txt to be cleaned up before fallback, stat err=%v", err)
	}
	got, err := os.ReadFile(filepath.Join(dstDir, "good.txt"))
	if err != nil || string(got) != "healthy-cache" {
		t.Fatalf("fallback good.txt=%q err=%v", got, err)
	}
}
