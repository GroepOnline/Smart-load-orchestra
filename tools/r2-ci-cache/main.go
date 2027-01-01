// Command r2-ci-cache provides pure-stdlib Cloudflare R2 CI cache and artifact offload helpers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultRestoreTimeout  = 3 * time.Minute
	defaultSaveTimeout     = 4 * time.Minute
	defaultArtifactTimeout = 1 * time.Minute
	defaultMaxArchiveBytes = int64(2) << 30 // 2 GiB safety ceiling
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	case "restore-cache":
		return runRestoreCache(rest, stdout, stderr)
	case "save-cache":
		return runSaveCache(rest, stdout, stderr)
	case "upload-artifact":
		return runUploadArtifact(rest, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "r2-ci-cache: unknown subcommand %q\n", sub)
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage: r2-ci-cache <subcommand> [flags]")
	_, _ = fmt.Fprintln(w, "Subcommands:")
	_, _ = fmt.Fprintln(w, "  restore-cache   Restore a tar.gz cache archive from Cloudflare R2 into a directory")
	_, _ = fmt.Fprintln(w, "  save-cache      Pack a directory into a tar.gz archive and upload it to Cloudflare R2")
	_, _ = fmt.Fprintln(w, "  upload-artifact Upload a single CI artifact file to Cloudflare R2")
}

func clientFromEnv(timeout time.Duration) (*r2Client, bool, error) {
	endpoint := strings.TrimSpace(os.Getenv("R2_CI_CACHE_ENDPOINT"))
	bucket := strings.TrimSpace(os.Getenv("R2_CI_CACHE_BUCKET"))
	accessKey := strings.TrimSpace(os.Getenv("R2_CI_CACHE_ACCESS_KEY_ID"))
	secretKey := strings.TrimSpace(os.Getenv("R2_CI_CACHE_SECRET_ACCESS_KEY"))
	if endpoint == "" || bucket == "" || accessKey == "" || secretKey == "" {
		return nil, false, nil
	}
	client, err := newR2Client(r2Config{
		Endpoint:        endpoint,
		Bucket:          bucket,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		Region:          defaultR2Region,
		HTTPClient:      &http.Client{Timeout: timeout},
	})
	if err != nil {
		return nil, true, err
	}
	return client, true, nil
}

func handleOutcome(action string, err error, failOpen bool, stderr io.Writer) int {
	if err == nil {
		return 0
	}
	if failOpen {
		_, _ = fmt.Fprintf(stderr, "r2-ci-cache %s: warning (fail-open): %v\n", action, err)
		return 0
	}
	_, _ = fmt.Fprintf(stderr, "r2-ci-cache %s: %v\n", action, err)
	return 1
}

func joinObjectKey(prefix, key string) string {
	p := strings.Trim(strings.TrimSpace(prefix), "/")
	k := strings.TrimLeft(strings.TrimSpace(key), "/")
	if p == "" {
		return k
	}
	return path.Join(p, k)
}

func runRestoreCache(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("restore-cache", flag.ContinueOnError)
	fs.SetOutput(stderr)
	prefix := fs.String("prefix", "", "Object key prefix inside the R2 bucket")
	key := fs.String("key", "", "Primary cache object key")
	fallbackKey := fs.String("fallback-key", "", "Optional fallback cache object key on miss")
	dir := fs.String("dir", "", "Destination directory to extract into")
	timeout := fs.Duration("timeout", defaultRestoreTimeout, "HTTP timeout for restore")
	failOpen := fs.Bool("fail-open", true, "Exit 0 with warning if R2 is unavailable or corrupt")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if strings.TrimSpace(*key) == "" || strings.TrimSpace(*dir) == "" {
		_, _ = fmt.Fprintln(stderr, "r2-ci-cache restore-cache: --key and --dir are required")
		return 2
	}
	client, configured, err := clientFromEnv(*timeout)
	if !configured {
		_, _ = fmt.Fprintln(stdout, "r2-ci-cache: R2 not configured; skipping restore")
		return 0
	}
	if err != nil {
		return handleOutcome("restore-cache", err, *failOpen, stderr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	keys := []string{joinObjectKey(*prefix, *key)}
	if strings.TrimSpace(*fallbackKey) != "" {
		keys = append(keys, joinObjectKey(*prefix, *fallbackKey))
	}
	if err := restoreFromCandidates(ctx, client, keys, *dir, stdout, stderr); err != nil {
		return handleOutcome("restore-cache", err, *failOpen, stderr)
	}
	return 0
}

func restoreFromCandidates(ctx context.Context, client *r2Client, keys []string, dir string, stdout, stderr io.Writer) error {
	var lastErr error
	for i, objectKey := range keys {
		body, found, err := client.GetObject(ctx, objectKey)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		count, unpackErr := unpackArchiveToDir(body, dir)
		closeErr := body.Close()
		if err := errors.Join(unpackErr, closeErr); err != nil {
			_ = cleanDirContents(dir)
			lastErr = fmt.Errorf("unpack %s: %w", objectKey, err)
			if i+1 < len(keys) {
				_, _ = fmt.Fprintf(stderr, "r2-ci-cache: failed to unpack %s (%v); trying next candidate\n", objectKey, err)
			}
			continue
		}
		_, _ = fmt.Fprintf(stdout, "r2-ci-cache: restored %s (%d entries) into %s\n", objectKey, count, dir)
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	_, _ = fmt.Fprintf(stdout, "r2-ci-cache: cache miss for %s\n", keys[0])
	return nil
}

func cleanDirContents(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var errs []error
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func runSaveCache(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("save-cache", flag.ContinueOnError)
	fs.SetOutput(stderr)
	prefix := fs.String("prefix", "", "Object key prefix inside the R2 bucket")
	key := fs.String("key", "", "Cache object key")
	alsoKey := fs.String("also-key", "", "Optional additional cache object key (e.g. latest fallback alias) to upload the same archive to")
	dir := fs.String("dir", "", "Source directory to pack")
	skipIfExists := fs.Bool("skip-if-exists", false, "Skip packing and upload if object already exists")
	maxBytes := fs.Int64("max-bytes", defaultMaxArchiveBytes, "Maximum compressed archive size in bytes")
	timeout := fs.Duration("timeout", defaultSaveTimeout, "HTTP timeout for save")
	failOpen := fs.Bool("fail-open", true, "Exit 0 with warning if R2 upload fails")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if strings.TrimSpace(*key) == "" || strings.TrimSpace(*dir) == "" {
		_, _ = fmt.Fprintln(stderr, "r2-ci-cache save-cache: --key and --dir are required")
		return 2
	}
	client, configured, err := clientFromEnv(*timeout)
	if !configured {
		_, _ = fmt.Fprintln(stdout, "r2-ci-cache: R2 not configured; skipping save")
		return 0
	}
	if err != nil {
		return handleOutcome("save-cache", err, *failOpen, stderr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	objectKey := joinObjectKey(*prefix, *key)
	aliasKey := ""
	if strings.TrimSpace(*alsoKey) != "" {
		aliasKey = joinObjectKey(*prefix, *alsoKey)
	}
	if err := saveDirectoryToR2(ctx, client, objectKey, aliasKey, *dir, *skipIfExists, *maxBytes, stdout); err != nil {
		return handleOutcome("save-cache", err, *failOpen, stderr)
	}
	return 0
}

func saveDirectoryToR2(ctx context.Context, client *r2Client, objectKey, aliasKey, dir string, skipIfExists bool, maxBytes int64, stdout io.Writer) error {
	if skipIfExists {
		exists, err := client.HeadObject(ctx, objectKey)
		if err != nil {
			return err
		}
		if exists {
			_, _ = fmt.Fprintf(stdout, "r2-ci-cache: %s already exists; skipping upload\n", objectKey)
			return nil
		}
	}
	info, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			_, _ = fmt.Fprintf(stdout, "r2-ci-cache: %s does not exist; skipping save\n", dir)
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("source path %q is not a directory", dir)
	}

	tmpFile, err := os.CreateTemp("", "r2-ci-cache-*.tar.gz")
	if err != nil {
		return fmt.Errorf("create temp archive: %w", err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer func() { _ = os.Remove(tmpPath) }()

	size, count, err := packDirToArchive(dir, tmpPath)
	if err != nil {
		return err
	}
	if count == 0 {
		_, _ = fmt.Fprintf(stdout, "r2-ci-cache: %s is empty; skipping save\n", dir)
		return nil
	}
	if maxBytes > 0 && size > maxBytes {
		return fmt.Errorf("archive %s size %d exceeds max-bytes %d", objectKey, size, maxBytes)
	}
	if err := uploadArchiveKeys(ctx, client, objectKey, aliasKey, tmpPath, size); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "r2-ci-cache: saved %s (%d entries, %d bytes)\n", objectKey, count, size)
	return nil
}

func uploadArchiveKeys(ctx context.Context, client *r2Client, objectKey, aliasKey, tmpPath string, size int64) error {
	if err := uploadFileToR2(ctx, client, objectKey, tmpPath, size, "application/gzip"); err != nil {
		return err
	}
	if aliasKey != "" && aliasKey != objectKey {
		return uploadFileToR2(ctx, client, aliasKey, tmpPath, size, "application/gzip")
	}
	return nil
}

func runUploadArtifact(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("upload-artifact", flag.ContinueOnError)
	fs.SetOutput(stderr)
	key := fs.String("key", "", "Destination object key inside the R2 bucket")
	filePath := fs.String("file", "", "Path to local artifact file")
	contentType := fs.String("content-type", "application/octet-stream", "HTTP Content-Type header")
	timeout := fs.Duration("timeout", defaultArtifactTimeout, "HTTP timeout for upload")
	failOpen := fs.Bool("fail-open", true, "Exit 0 with warning if R2 upload fails")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if strings.TrimSpace(*key) == "" || strings.TrimSpace(*filePath) == "" {
		_, _ = fmt.Fprintln(stderr, "r2-ci-cache upload-artifact: --key and --file are required")
		return 2
	}
	client, configured, err := clientFromEnv(*timeout)
	if !configured {
		_, _ = fmt.Fprintln(stdout, "r2-ci-cache: R2 not configured; skipping artifact upload")
		return 0
	}
	if err != nil {
		return handleOutcome("upload-artifact", err, *failOpen, stderr)
	}
	stat, err := os.Stat(*filePath)
	if err != nil {
		return handleOutcome("upload-artifact", fmt.Errorf("stat %s: %w", *filePath, err), *failOpen, stderr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if err := uploadFileToR2(ctx, client, *key, *filePath, stat.Size(), *contentType); err != nil {
		return handleOutcome("upload-artifact", err, *failOpen, stderr)
	}
	_, _ = fmt.Fprintf(stdout, "r2-ci-cache: uploaded artifact %s (%d bytes)\n", *key, stat.Size())
	return 0
}

func uploadFileToR2(ctx context.Context, client *r2Client, objectKey, filePath string, size int64, contentType string) error {
	f, err := os.Open(filePath) //nolint:gosec // caller-specified artifact or temp archive path
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer func() { _ = f.Close() }()
	return client.PutObject(ctx, objectKey, f, size, contentType)
}
