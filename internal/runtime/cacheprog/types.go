package cacheprog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	BridgeWorkerCap       = 4
	BridgeQueueCap        = 64
	GoCacheProgEnvVarName = "GOCACHEPROG"
)

// Doer executes outbound HTTP requests for presigned cache transfers.
type Doer interface {
	Do(*http.Request) (*http.Response, error)
}

// AttemptCacheConfig mirrors the non-secret remote build cache metadata
// returned by GET /v1/node/attempts/{attId}/job.
type AttemptCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem is one object key and HTTP method requested from
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignItem struct {
	Key       string `json:"key"`
	Method    string `json:"method"`
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// CachePresignBatchRequest is the request body for
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignBatchRequest struct {
	Items []CachePresignItem `json:"items"`
}

// PresignedCacheItem is one scoped presigned URL returned by Plane 2.
type PresignedCacheItem struct {
	Key       string            `json:"key"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// CachePresignBatchResponse is the response body for
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// AttemptCachePresignPlane is the narrow Plane 2 surface used by the host-side
// GOCACHEPROG bridge to mint lease- and fence-validated batch cache URLs.
type AttemptCachePresignPlane interface {
	PresignCacheBatch(ctx context.Context, attemptID string, fenceToken int64, items []CachePresignItem) (CachePresignBatchResponse, error)
}

// AttemptBridgeStartParams configures starting a per-attempt remote cache bridge.
type AttemptBridgeStartParams struct {
	CacheConfig       *AttemptCacheConfig
	CachePolicy       string
	Plane             AttemptCachePresignPlane
	CacheProgBinary   string
	Workspace         string
	LeaseGoBuildDir   string
	AttemptID         string
	FenceToken        int64
	RequestTimeout    time.Duration
	FallbackTimeout   time.Duration
	UploadConcurrency int
	Logger            *slog.Logger
}

// PolicyDisablesRemoteCache reports whether policy turns off remote build caching.
func PolicyDisablesRemoteCache(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

// StartAttemptBridge starts a host-side RemoteCacheBridge for an attempt when
// remote caching is enabled and returns the bridge, formatted GOCACHEPROG env
// value, and executable path to bind read-only into the sandbox.
func StartAttemptBridge(p AttemptBridgeStartParams) (*RemoteCacheBridge, string, string, error) {
	if p.CacheConfig == nil || PolicyDisablesRemoteCache(p.CachePolicy) || p.Plane == nil {
		return nil, "", "", nil
	}
	binPath := p.CacheProgBinary
	if binPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, "", "", fmt.Errorf("runtime: resolve cacheprog executable: %w", err)
		}
		binPath = exe
	}
	localDir := filepath.Join(p.Workspace, "cache", "go-build")
	if p.LeaseGoBuildDir != "" {
		localDir = p.LeaseGoBuildDir
	}
	reqTimeout := p.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = p.FallbackTimeout
	}
	workers := p.UploadConcurrency
	if workers < 1 {
		workers = min(max(goruntime.GOMAXPROCS(0), 1), BridgeWorkerCap)
	}
	sockDir, err := createAttemptSocketDir()
	if err != nil {
		return nil, "", "", fmt.Errorf("runtime: create cache bridge socket dir: %w", err)
	}
	sockPath := filepath.Join(sockDir, cacheBridgeSockName)
	readOnly := strings.EqualFold(strings.TrimSpace(p.CacheConfig.Mode), "read_only")
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           sockPath,
		RemoveSocketDir:      true,
		LocalDir:             localDir,
		AttemptID:            p.AttemptID,
		FenceToken:           p.FenceToken,
		Plane:                p.Plane,
		ReadOnly:             readOnly,
		RequestTimeout:       reqTimeout,
		MaxConcurrentUploads: workers,
		UploadQueueSize:      BridgeQueueCap,
		Logger:               p.Logger,
	})
	if err != nil {
		_ = os.RemoveAll(sockDir)
		return nil, "", "", err
	}
	goCacheProg, err := FormatGoCacheProg(binPath, bridge.SocketPath())
	if err != nil {
		_ = bridge.Close(0)
		return nil, "", "", err
	}
	return bridge, goCacheProg, binPath, nil
}

func createAttemptSocketDir() (string, error) {
	if dir, err := os.MkdirTemp("/tmp", "slo-cp-*"); err == nil {
		return dir, nil
	}
	return os.MkdirTemp("", "slo-cp-*")
}

// ValidatePresignBatch validates the items in a cache presign batch request.
func ValidatePresignBatch(items []CachePresignItem) error {
	if len(items) == 0 {
		return errors.New("runtime: cache presign batch requires at least one item")
	}
	for _, item := range items {
		if strings.TrimSpace(item.Key) == "" || (item.Method != http.MethodGet && item.Method != http.MethodPut) {
			return errors.New("runtime: cache presign item requires key and GET or PUT method")
		}
	}
	return nil
}

// PrepareAttemptBridge starts the attempt remote cache bridge when enabled and
// returns the bridge, optional GOCACHEPROG env entry, extra read-only binary
// path, and finalizer closure that drains uploads and returns telemetry.
func PrepareAttemptBridge(p AttemptBridgeStartParams) (*RemoteCacheBridge, string, string, func() *domain.AttemptCacheTelemetry, error) {
	bridge, goCacheProg, binPath, err := StartAttemptBridge(p)
	if err != nil || bridge == nil {
		return bridge, goCacheProg, binPath, nil, err
	}
	drainTimeout := p.RequestTimeout
	if drainTimeout <= 0 {
		drainTimeout = p.FallbackTimeout
	}
	finalize := func() *domain.AttemptCacheTelemetry {
		stats := bridge.Close(drainTimeout)
		return &stats
	}
	return bridge, goCacheProg, binPath, finalize, nil
}

// SandboxReadOnlyPaths returns the host paths (cacheprog binary and per-attempt
// socket file) that must be bind-mounted read-only into the attempt sandbox.
func SandboxReadOnlyPaths(binPath string, bridge *RemoteCacheBridge) []string {
	var paths []string
	if binPath != "" {
		paths = append(paths, binPath)
	}
	if bridge != nil && bridge.SocketPath() != "" {
		paths = append(paths, bridge.SocketPath())
	}
	return paths
}

// JoinCleanup returns a cleanup function that runs every non-nil callback in
// order and joins any returned errors.
func JoinCleanup(fns ...func() error) func() error {
	return func() error {
		var errs []error
		for _, fn := range fns {
			if fn != nil {
				if err := fn(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		return errors.Join(errs...)
	}
}

// FormatGoCacheProg formats a GOCACHEPROG command line compatible with Go's
// cmd/internal/quoted.Split (no backslash unescaping inside quotes).
func FormatGoCacheProg(binPath, sockPath string) (string, error) {
	args := []string{binPath, "cacheprog", "--socket", sockPath}
	var b strings.Builder
	for i, arg := range args {
		if i > 0 {
			b.WriteByte(' ')
		}
		quotedArg, err := quoteGoArg(arg)
		if err != nil {
			return "", fmt.Errorf("runtime: format GOCACHEPROG: %w", err)
		}
		b.WriteString(quotedArg)
	}
	return b.String(), nil
}

func quoteGoArg(arg string) (string, error) {
	var sawSpace, sawSingle, sawDouble bool
	for i := range len(arg) {
		switch arg[i] {
		case ' ', '\t', '\n', '\r':
			sawSpace = true
		case '\'':
			sawSingle = true
		case '"':
			sawDouble = true
		}
	}
	switch {
	case !sawSpace && !sawSingle && !sawDouble:
		return arg, nil
	case !sawSingle:
		return "'" + arg + "'", nil
	case !sawDouble:
		return `"` + arg + `"`, nil
	default:
		return "", fmt.Errorf("argument %q contains both single and double quotes", arg)
	}
}
