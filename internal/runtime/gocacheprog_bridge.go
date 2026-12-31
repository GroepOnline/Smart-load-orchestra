package runtime

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// Class A: Go GOCACHEPROG wire protocol command names and CAS key namespace.
// source: https://pkg.go.dev/cmd/go
// checked: 2026-12-31
const (
	goCacheProgCmdGet    = "get"
	goCacheProgCmdPut    = "put"
	goCacheProgCmdClose  = "close"
	goCacheProgKeyPrefix = "gocache/v1"
)

var (
	defaultCacheBridgeTimeout          = 5 * time.Second
	defaultCacheBridgeUploadWorkers    = 4
	defaultCacheBridgeMaxActionMetaLen = int64(64 * 1024)
)

// RemoteCacheConfig mirrors the non-secret CacheStore metadata returned in
// AttemptJob when remote caching is enabled for the attempt.
type RemoteCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem describes one relative CAS key and HTTP method to presign.
type CachePresignItem struct {
	Key       string `json:"key"`
	Method    string `json:"method"`
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// CachePresignBatchRequest is the POST /v1/node/attempts/{attId}/cache/presign body.
type CachePresignBatchRequest struct {
	Items []CachePresignItem `json:"items"`
}

// PresignedCacheItem mirrors one presigned cache object URL from Plane 2.
type PresignedCacheItem struct {
	Key       string            `json:"key"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// CachePresignBatchResponse mirrors the response of PresignCacheBatch.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// CachePresignPlane is the narrow Plane 2 surface required by the GOCACHEPROG
// bridge to mint attempt-scoped presigned GET and PUT URLs.
type CachePresignPlane interface {
	PresignCacheBatch(ctx context.Context, attemptID string, fenceToken int64, req CachePresignBatchRequest) (CachePresignBatchResponse, error)
}

// PresignCacheBatch requests trust-tier- and tenant-scoped presigned cache URLs
// for the active attempt under the presented fence token; expected status 200.
func (c *NodeClient) PresignCacheBatch(ctx context.Context, attemptID string, fenceToken int64, req CachePresignBatchRequest) (CachePresignBatchResponse, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return CachePresignBatchResponse{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return CachePresignBatchResponse{}, err
	}
	if len(req.Items) == 0 {
		return CachePresignBatchResponse{}, errors.New("runtime: cache presign batch requires at least one item")
	}
	var out CachePresignBatchResponse
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/presign", req, &out, http.StatusOK, &fenceToken); err != nil {
		return CachePresignBatchResponse{}, err
	}
	if strings.TrimSpace(out.CacheStoreID) == "" || len(out.Items) != len(req.Items) {
		return CachePresignBatchResponse{}, errors.New("runtime: cache presign response item count mismatch")
	}
	return out, nil
}

// HTTPDoer is the minimal outbound HTTP client surface used by GoCacheBridge.
// Callers in production rely on the default pkg/httpclient transport.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// GoCacheBridgeConfig configures the per-attempt runner-side GOCACHEPROG bridge.
type GoCacheBridgeConfig struct {
	Plane                CachePresignPlane
	AttemptID            string
	FenceToken           int64
	LocalDir             string
	SocketPath           string
	RequestTimeout       time.Duration
	MaxConcurrentUploads int
	HTTPClient           HTTPDoer
	Logger               *slog.Logger
	Clock                domain.Clock
}

type cacheActionEntry struct {
	OutputID string    `json:"output_id"`
	Size     int64     `json:"size"`
	Time     time.Time `json:"time"`
}

// GoCacheBridge serves layered local-disk + presigned remote CAS cache
// operations over a per-attempt Unix domain socket so sandboxed Go builds never
// see node JWTs or CacheStore credentials.
type GoCacheBridge struct {
	plane          CachePresignPlane
	attemptID      string
	fenceToken     int64
	actionsDir     string
	outputsDir     string
	socketPath     string
	requestTimeout time.Duration
	httpClient     HTTPDoer
	logger         *slog.Logger
	clock          domain.Clock

	uploadSem chan struct{}
	uploadWG  sync.WaitGroup
	listener  net.Listener
	server    *http.Server
	closeOnce sync.Once
	seq       atomic.Uint64

	cacheHits           atomic.Int64
	cacheMisses         atomic.Int64
	remoteHits          atomic.Int64
	remoteMisses        atomic.Int64
	remoteDownloadBytes atomic.Int64
	remoteUploadBytes   atomic.Int64
	remoteTransferMs    atomic.Int64
}

// StartGoCacheBridge initializes the local CAS directories and starts the
// Unix-socket RPC server for one attempt.
func StartGoCacheBridge(cfg GoCacheBridgeConfig) (*GoCacheBridge, error) {
	if cfg.LocalDir == "" || cfg.SocketPath == "" {
		return nil, errors.New("runtime: cache bridge requires local dir and socket path")
	}
	actionsDir := filepath.Join(cfg.LocalDir, "cas", "actions")
	outputsDir := filepath.Join(cfg.LocalDir, "cas", "outputs")
	for _, dir := range []string{actionsDir, outputsDir, filepath.Dir(cfg.SocketPath)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("runtime: create cache bridge dir: %w", err)
		}
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = defaultCacheBridgeTimeout
	}
	workers := cfg.MaxConcurrentUploads
	if workers <= 0 {
		workers = defaultCacheBridgeUploadWorkers
	}
	client := cfg.HTTPClient
	if client == nil {
		c, err := httpclient.New("runner", "v1")
		if err != nil {
			return nil, fmt.Errorf("runtime: cache bridge http client: %w", err)
		}
		c.Timeout = timeout
		client = c
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	_ = os.Remove(cfg.SocketPath)
	ln, err := net.Listen("unix", cfg.SocketPath)
	if err != nil {
		return nil, fmt.Errorf("runtime: listen cache bridge socket: %w", err)
	}
	if err := os.Chmod(cfg.SocketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(cfg.SocketPath)
		return nil, fmt.Errorf("runtime: chmod cache bridge socket: %w", err)
	}
	b := &GoCacheBridge{
		plane:          cfg.Plane,
		attemptID:      cfg.AttemptID,
		fenceToken:     cfg.FenceToken,
		actionsDir:     actionsDir,
		outputsDir:     outputsDir,
		socketPath:     cfg.SocketPath,
		requestTimeout: timeout,
		httpClient:     client,
		logger:         logger,
		clock:          cfg.Clock,
		uploadSem:      make(chan struct{}, workers),
		listener:       ln,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/get", b.handleGet)
	mux.HandleFunc("/put", b.handlePut)
	mux.HandleFunc("/close", b.handleClose)
	b.server = &http.Server{Handler: mux, ReadHeaderTimeout: timeout}
	go func() {
		_ = b.server.Serve(ln)
	}()
	return b, nil
}

// SocketPath returns the Unix domain socket path bound by the bridge.
func (b *GoCacheBridge) SocketPath() string { return b.socketPath }

// Stats returns a point-in-time snapshot of per-attempt cache telemetry.
func (b *GoCacheBridge) Stats() domain.CacheTelemetry {
	return domain.CacheTelemetry{
		CacheHits:           b.cacheHits.Load(),
		CacheMisses:         b.cacheMisses.Load(),
		RemoteHits:          b.remoteHits.Load(),
		RemoteMisses:        b.remoteMisses.Load(),
		RemoteDownloadBytes: b.remoteDownloadBytes.Load(),
		RemoteUploadBytes:   b.remoteUploadBytes.Load(),
		RemoteTransferMs:    b.remoteTransferMs.Load(),
	}
}

// Close flushes bounded in-flight uploads, stops the Unix socket server, and
// removes the socket file.
func (b *GoCacheBridge) Close() error {
	var closeErr error
	b.closeOnce.Do(func() {
		b.waitUploadsBounded()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), b.requestTimeout)
		defer cancel()
		if b.server != nil {
			closeErr = b.server.Shutdown(shutdownCtx)
		}
		_ = os.Remove(b.socketPath)
	})
	return closeErr
}

func (b *GoCacheBridge) waitUploadsBounded() {
	done := make(chan struct{})
	go func() {
		b.uploadWG.Wait()
		close(done)
	}()
	timer := time.NewTimer(b.requestTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		b.logger.Warn("cache bridge close timed out waiting for remote uploads", "attempt_id", b.attemptID)
	}
}

func (b *GoCacheBridge) now() time.Time {
	if b.clock != nil {
		return b.clock.Now().UTC()
	}
	return clock.NowUTC()
}

func (b *GoCacheBridge) actionFilePath(actionHex string) string {
	return filepath.Join(b.actionsDir, actionHex+".json")
}

func (b *GoCacheBridge) outputFilePath(outputHex string) string {
	return filepath.Join(b.outputsDir, outputHex)
}

func remoteActionKey(actionHex string) string {
	return goCacheProgKeyPrefix + "/actions/" + actionHex + ".json"
}

func remoteOutputKey(outputHex string) string {
	return goCacheProgKeyPrefix + "/outputs/" + outputHex
}

func validHexID(raw string) bool {
	if len(raw) == 0 || len(raw) > 128 || len(raw)%2 != 0 {
		return false
	}
	for i := range len(raw) {
		c := raw[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func (b *GoCacheBridge) writeFileAtomic(dst string, data []byte) error {
	tmp := fmt.Sprintf("%s.tmp-%d", dst, b.seq.Add(1))
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Get checks local disk first and falls back to presigned remote CAS on miss.
// Remote errors or timeouts fail open to a cache miss with structured warnings.
func (b *GoCacheBridge) Get(ctx context.Context, actionID []byte) (outputID []byte, diskPath string, size int64, putTime time.Time, hit bool) {
	actionHex := hex.EncodeToString(actionID)
	if !validHexID(actionHex) {
		b.cacheMisses.Add(1)
		return nil, "", 0, time.Time{}, false
	}
	if entry, path, ok := b.getLocal(actionHex); ok {
		outBytes, err := hex.DecodeString(entry.OutputID)
		if err == nil {
			b.cacheHits.Add(1)
			return outBytes, path, entry.Size, entry.Time, true
		}
	}
	if b.plane == nil {
		b.cacheMisses.Add(1)
		return nil, "", 0, time.Time{}, false
	}
	entry, path, ok := b.getRemote(ctx, actionHex)
	if !ok {
		b.cacheMisses.Add(1)
		b.remoteMisses.Add(1)
		return nil, "", 0, time.Time{}, false
	}
	outBytes, err := hex.DecodeString(entry.OutputID)
	if err != nil {
		b.cacheMisses.Add(1)
		b.remoteMisses.Add(1)
		return nil, "", 0, time.Time{}, false
	}
	b.cacheHits.Add(1)
	b.remoteHits.Add(1)
	return outBytes, path, entry.Size, entry.Time, true
}

func (b *GoCacheBridge) getLocal(actionHex string) (cacheActionEntry, string, bool) {
	raw, err := os.ReadFile(b.actionFilePath(actionHex))
	if err != nil {
		return cacheActionEntry{}, "", false
	}
	var entry cacheActionEntry
	if err := json.Unmarshal(raw, &entry); err != nil || !validHexID(entry.OutputID) {
		return cacheActionEntry{}, "", false
	}
	outPath := b.outputFilePath(entry.OutputID)
	info, err := os.Stat(outPath)
	if err != nil || info.IsDir() || info.Size() != entry.Size {
		return cacheActionEntry{}, "", false
	}
	return entry, outPath, true
}

// Put persists the compiled output locally and schedules a bounded async upload
// to remote CAS. Local disk persistence always succeeds independently of remote
// availability.
func (b *GoCacheBridge) Put(actionID, outputID, body []byte) (string, error) {
	actionHex := hex.EncodeToString(actionID)
	outputHex := hex.EncodeToString(outputID)
	if !validHexID(actionHex) || !validHexID(outputHex) {
		return "", errors.New("runtime: invalid action or output id")
	}
	outPath := b.outputFilePath(outputHex)
	if err := b.writeFileAtomic(outPath, body); err != nil {
		return "", err
	}
	entry := cacheActionEntry{
		OutputID: outputHex,
		Size:     int64(len(body)),
		Time:     b.now(),
	}
	metaBytes, err := json.Marshal(entry)
	if err != nil {
		return "", err
	}
	if err := b.writeFileAtomic(b.actionFilePath(actionHex), metaBytes); err != nil {
		return "", err
	}
	b.scheduleRemoteUpload(actionHex, outputHex, body, metaBytes)
	return outPath, nil
}

type bridgeGetReq struct {
	ActionID []byte `json:"action_id"`
}

type bridgeGetResp struct {
	Miss     bool       `json:"miss,omitempty"`
	OutputID []byte     `json:"output_id,omitempty"`
	Size     int64      `json:"size,omitempty"`
	Time     *time.Time `json:"time,omitempty"`
	DiskPath string     `json:"disk_path,omitempty"`
}

type bridgePutReq struct {
	ActionID []byte `json:"action_id"`
	OutputID []byte `json:"output_id"`
	Body     []byte `json:"body,omitempty"`
}

type bridgePutResp struct {
	DiskPath string `json:"disk_path,omitempty"`
	Err      string `json:"err,omitempty"`
}

func (b *GoCacheBridge) handleGet(w http.ResponseWriter, r *http.Request) {
	var req bridgeGetReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	outID, diskPath, size, putTime, hit := b.Get(r.Context(), req.ActionID)
	resp := bridgeGetResp{Miss: !hit}
	if hit {
		resp.OutputID = outID
		resp.Size = size
		resp.DiskPath = diskPath
		if !putTime.IsZero() {
			t := putTime.UTC()
			resp.Time = &t
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (b *GoCacheBridge) handlePut(w http.ResponseWriter, r *http.Request) {
	var req bridgePutReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	diskPath, err := b.Put(req.ActionID, req.OutputID, req.Body)
	resp := bridgePutResp{DiskPath: diskPath}
	if err != nil {
		resp.Err = err.Error()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (b *GoCacheBridge) handleClose(w http.ResponseWriter, _ *http.Request) {
	b.waitUploadsBounded()
	w.WriteHeader(http.StatusOK)
}
