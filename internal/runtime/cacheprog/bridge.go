package cacheprog

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	cacheCASActionPrefix = "gocache/v1/action/"
	cacheCASOutputPrefix = "gocache/v1/output/"
	cacheBridgeSockName  = "cacheprog.sock"
	cacheLocalCASDirName = "cas"
	cacheLocalActSubdir  = "act"
	cacheLocalObjSubdir  = "obj"
)

// RemoteCacheBridgeConfig configures the host-side GOCACHEPROG Unix socket
// bridge for one active attempt.
type RemoteCacheBridgeConfig struct {
	SocketPath           string
	RemoveSocketDir      bool
	LocalDir             string
	AttemptID            string
	FenceToken           int64
	Plane                AttemptCachePresignPlane
	ReadOnly             bool
	HTTPClient           Doer
	Version              string
	RequestTimeout       time.Duration
	TransferTimeout      time.Duration
	FrameReadTimeout     time.Duration
	MaxObjectBytes       int64
	MaxConcurrentConns   int
	MaxConcurrentUploads int
	UploadQueueSize      int
	Logger               *slog.Logger
}

type cacheActionEntry struct {
	OutputIDHex  string `json:"output_id"`
	Size         int64  `json:"size"`
	TimeUnixNano int64  `json:"time_unix_nano"`
}

// RemoteCacheBridge serves Go's GOCACHEPROG protocol over a per-attempt Unix
// domain socket outside the sandbox. Lookups check local disk first before
// fetching from the presigned remote CAS, remote uploads are bounded in
// concurrency with explicit per-request timeouts, and all remote errors fail
// open to local disk so builds never break on remote cache outages.
type RemoteCacheBridge struct {
	cfg        RemoteCacheBridgeConfig
	actDir     string
	objDir     string
	client     Doer
	logger     *slog.Logger
	listener   net.Listener
	ctx        context.Context
	cancel     context.CancelFunc
	connCtx    context.Context
	connCancel context.CancelFunc
	conns      *cacheConnTracker
	uploads    *cacheUploadPool
	telemetry  cacheBridgeTelemetry
	connWG     sync.WaitGroup
	closeOnce  sync.Once
}

// StartRemoteCacheBridge validates cfg, initializes the local CAS directories,
// starts bounded remote upload workers, and listens on cfg.SocketPath.
func StartRemoteCacheBridge(parent context.Context, cfg RemoteCacheBridgeConfig) (*RemoteCacheBridge, error) {
	if err := validateRemoteCacheBridgeConfig(cfg); err != nil {
		return nil, err
	}
	actDir := filepath.Join(cfg.LocalDir, cacheLocalCASDirName, cacheLocalActSubdir)
	objDir := filepath.Join(cfg.LocalDir, cacheLocalCASDirName, cacheLocalObjSubdir)
	for _, dir := range []string{actDir, objDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("runtime: create local cache dir: %w", err)
		}
	}
	client, err := cacheBridgeHTTPClient(cfg)
	if err != nil {
		return nil, err
	}
	ln, err := openCacheBridgeListener(parent, cfg.SocketPath)
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(parent)
	connCtx, connCancel := context.WithCancel(ctx)
	b := &RemoteCacheBridge{
		cfg:        cfg,
		actDir:     actDir,
		objDir:     objDir,
		client:     client,
		logger:     logger,
		listener:   ln,
		ctx:        ctx,
		cancel:     cancel,
		connCtx:    connCtx,
		connCancel: connCancel,
		conns:      newCacheConnTracker(resolveMaxConcurrentConns(cfg.MaxConcurrentConns)),
	}
	b.uploads = newCacheUploadPool(cfg.MaxConcurrentUploads, cfg.UploadQueueSize, b.uploadRemote)
	b.connWG.Add(1)
	go b.acceptLoop()
	return b, nil
}

func validateRemoteCacheBridgeConfig(cfg RemoteCacheBridgeConfig) error {
	if strings.TrimSpace(cfg.SocketPath) == "" || strings.TrimSpace(cfg.LocalDir) == "" {
		return errors.New("runtime: cache bridge requires socket_path and local_dir")
	}
	if cfg.RequestTimeout <= 0 {
		return errors.New("runtime: cache bridge request timeout must be positive")
	}
	if cfg.MaxConcurrentUploads < 1 {
		return errors.New("runtime: cache bridge max concurrent uploads must be >= 1")
	}
	if cfg.UploadQueueSize < 1 {
		return errors.New("runtime: cache bridge upload queue size must be >= 1")
	}
	return nil
}

func cacheBridgeHTTPClient(cfg RemoteCacheBridgeConfig) (Doer, error) {
	if cfg.HTTPClient != nil {
		return cfg.HTTPClient, nil
	}
	ver := strings.TrimSpace(cfg.Version)
	if ver == "" {
		ver = "0.0.0-dev"
	}
	hc, err := httpclient.New("runner", ver)
	if err != nil {
		return nil, fmt.Errorf("runtime: cache bridge http client: %w", err)
	}
	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return hc, nil
}

func openCacheBridgeListener(ctx context.Context, socketPath string) (net.Listener, error) {
	sockDir := filepath.Dir(socketPath)
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		return nil, fmt.Errorf("runtime: create cache bridge socket dir: %w", err)
	}
	//nolint:gosec // G302: owner-only socket directory requires execute bit (0o700) for Unix socket traversal
	if err := os.Chmod(sockDir, 0o700); err != nil {
		return nil, fmt.Errorf("runtime: chmod cache bridge socket dir: %w", err)
	}
	_ = os.Remove(socketPath)
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("runtime: listen cache bridge socket: %w", err)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("runtime: chmod cache bridge socket: %w", err)
	}
	return ln, nil
}

// SocketPath returns the Unix domain socket path for GOCACHEPROG clients.
func (b *RemoteCacheBridge) SocketPath() string { return b.cfg.SocketPath }

// Telemetry returns a snapshot of the accumulated cache hit/miss and remote
// transfer counters for this attempt.
func (b *RemoteCacheBridge) Telemetry() domain.AttemptCacheTelemetry {
	return b.telemetry.snapshot()
}

// Close stops accepting new GOCACHEPROG connections, drains queued remote
// uploads up to drainTimeout, removes the socket file, and returns the final
// telemetry snapshot.
func (b *RemoteCacheBridge) Close(drainTimeout time.Duration) domain.AttemptCacheTelemetry {
	b.closeOnce.Do(func() {
		_ = b.listener.Close()
		b.connCancel()
		b.conns.closeAll()
		b.connWG.Wait()
		b.uploads.closeAndDrain(drainTimeout, b.cancel)
		b.cancel()
		_ = os.Remove(b.cfg.SocketPath)
		if b.cfg.RemoveSocketDir {
			_ = os.RemoveAll(filepath.Dir(b.cfg.SocketPath))
		}
	})
	return b.Telemetry()
}

func resolveMaxConcurrentConns(limit int) int {
	if limit > 0 {
		return limit
	}
	return defaultCacheMaxConcurrentConns
}

func (b *RemoteCacheBridge) frameReadTimeout() time.Duration {
	if b.cfg.FrameReadTimeout > 0 {
		return b.cfg.FrameReadTimeout
	}
	return defaultCacheFrameReadTimeout
}

func (b *RemoteCacheBridge) acceptLoop() {
	defer b.connWG.Done()
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return
		}
		added, closed := b.conns.add(conn)
		if closed {
			_ = conn.Close()
			return
		}
		if !added {
			b.logger.Warn("cache bridge max concurrent connections reached; rejecting connection", "limit", resolveMaxConcurrentConns(b.cfg.MaxConcurrentConns))
			_ = conn.Close()
			continue
		}
		b.connWG.Add(1)
		go func(c net.Conn) {
			defer b.connWG.Done()
			defer func() {
				b.conns.remove(c)
				_ = c.Close()
			}()
			b.serveConn(c)
		}(conn)
	}
}

func (b *RemoteCacheBridge) serveConn(conn net.Conn) {
	fr := newBoundedFrameReader(conn)
	enc := json.NewEncoder(conn)
	if err := enc.Encode(cacheProgResponse{
		ID:            0,
		KnownCommands: []string{cacheProgCmdGet, cacheProgCmdPut, cacheProgCmdClose},
	}); err != nil {
		return
	}
	for {
		remBudget, err := fr.waitForNextFrame(conn, defaultCacheHeaderMaxBytes)
		if err != nil {
			if errors.Is(err, errFrameTooLarge) {
				_ = enc.Encode(cacheProgResponse{ID: 0, Err: err.Error()})
			}
			return
		}
		if err := conn.SetReadDeadline(clock.Now().Add(b.frameReadTimeout())); err != nil {
			return
		}
		var req cacheProgRequest
		if err := fr.decode(&req, remBudget); err != nil {
			if errors.Is(err, errFrameTooLarge) {
				_ = enc.Encode(cacheProgResponse{ID: 0, Err: err.Error()})
			}
			return
		}
		var resp cacheProgResponse
		switch req.Command {
		case cacheProgCmdGet:
			_ = conn.SetReadDeadline(time.Time{})
			resp = b.handleGet(req)
		case cacheProgCmdPut:
			body, errResp, ok := b.readPutBody(conn, fr, req)
			if !ok {
				_ = enc.Encode(errResp)
				return
			}
			_ = conn.SetReadDeadline(time.Time{})
			resp = b.handlePut(req, body)
		case cacheProgCmdClose:
			_ = enc.Encode(cacheProgResponse{ID: req.ID})
			return
		default:
			_ = conn.SetReadDeadline(time.Time{})
			resp = cacheProgResponse{ID: req.ID, Err: fmt.Sprintf("unknown command %q", req.Command)}
		}
		if err := enc.Encode(resp); err != nil {
			return
		}
	}
}

func (b *RemoteCacheBridge) readPutBody(conn net.Conn, fr *boundedFrameReader, req cacheProgRequest) ([]byte, cacheProgResponse, bool) {
	if req.BodySize < 0 {
		return nil, cacheProgResponse{ID: req.ID, Err: "body_size must be non-negative"}, false
	}
	maxObj := b.maxObjectBytes()
	if req.BodySize > maxObj {
		return nil, cacheProgResponse{ID: req.ID, Err: fmt.Sprintf("body_size %d exceeds limit %d", req.BodySize, maxObj)}, false
	}
	if req.BodySize == 0 {
		return nil, cacheProgResponse{}, true
	}
	if err := conn.SetReadDeadline(clock.Now().Add(b.frameReadTimeout())); err != nil {
		return nil, cacheProgResponse{ID: req.ID, Err: "read deadline error"}, false
	}
	var body []byte
	bodyLimit := min(base64BodyFrameLimit(req.BodySize), base64BodyFrameLimit(maxObj))
	if err := fr.decode(&body, bodyLimit); err != nil {
		return nil, cacheProgResponse{ID: req.ID, Err: err.Error()}, false
	}
	if int64(len(body)) != req.BodySize {
		return nil, cacheProgResponse{ID: req.ID, Err: fmt.Sprintf("body size mismatch: got %d, want %d", len(body), req.BodySize)}, false
	}
	return body, cacheProgResponse{}, true
}

func (b *RemoteCacheBridge) handleGet(req cacheProgRequest) cacheProgResponse {
	actionHex := hex.EncodeToString(req.ActionID)
	if actionHex == "" {
		return cacheProgResponse{ID: req.ID, Miss: true}
	}
	if entry, objPath, ok := b.lookupLocal(actionHex); ok {
		b.telemetry.recordHit(false)
		return b.hitResponse(req.ID, entry, objPath)
	}
	remoteAttempted := b.cfg.Plane != nil
	if remoteAttempted {
		if entry, objPath, ok := b.fetchRemote(actionHex); ok {
			b.telemetry.recordHit(true)
			return b.hitResponse(req.ID, entry, objPath)
		}
	}
	b.telemetry.recordMiss(remoteAttempted)
	return cacheProgResponse{ID: req.ID, Miss: true}
}

func (b *RemoteCacheBridge) hitResponse(id int64, entry cacheActionEntry, objPath string) cacheProgResponse {
	outID, err := hex.DecodeString(entry.OutputIDHex)
	if err != nil {
		return cacheProgResponse{ID: id, Miss: true}
	}
	t := time.Unix(0, entry.TimeUnixNano).UTC()
	return cacheProgResponse{
		ID:       id,
		OutputID: outID,
		Size:     entry.Size,
		Time:     &t,
		DiskPath: objPath,
	}
}

func (b *RemoteCacheBridge) lookupLocal(actionHex string) (cacheActionEntry, string, bool) {
	raw, err := os.ReadFile(filepath.Join(b.actDir, actionHex)) //nolint:gosec // hex-encoded filename under local cache dir
	if err != nil {
		return cacheActionEntry{}, "", false
	}
	var entry cacheActionEntry
	if err := json.Unmarshal(raw, &entry); err != nil || !isValidHexID(entry.OutputIDHex) {
		return cacheActionEntry{}, "", false
	}
	objPath := filepath.Join(b.objDir, entry.OutputIDHex)
	info, err := os.Stat(objPath)
	if err != nil || info.IsDir() || info.Size() != entry.Size {
		return cacheActionEntry{}, "", false
	}
	return entry, objPath, true
}

func (b *RemoteCacheBridge) handlePut(req cacheProgRequest, body []byte) cacheProgResponse {
	actionHex := hex.EncodeToString(req.ActionID)
	outputHex := hex.EncodeToString(req.OutputID)
	if actionHex == "" || outputHex == "" {
		return cacheProgResponse{ID: req.ID, Err: "action_id and output_id are required"}
	}
	if len(req.OutputID) != sha256.Size {
		return cacheProgResponse{ID: req.ID, Err: "output_id must be a 32-byte SHA-256 digest"}
	}
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], req.OutputID) {
		return cacheProgResponse{ID: req.ID, Err: "output_id does not match sha256 digest of body"}
	}
	objPath := filepath.Join(b.objDir, outputHex)
	if info, err := os.Stat(objPath); err != nil || info.Size() != int64(len(body)) {
		if err := writeFileAtomic(objPath, body); err != nil {
			b.logger.Warn("local cache object write failed", "action_id", actionHex, "output_id", outputHex, "error", err)
			return cacheProgResponse{ID: req.ID, Err: "cache object write failed"}
		}
	}
	entry := cacheActionEntry{
		OutputIDHex:  outputHex,
		Size:         int64(len(body)),
		TimeUnixNano: clock.Now().UTC().UnixNano(),
	}
	metaBytes, err := json.Marshal(entry)
	if err != nil {
		b.logger.Warn("local cache metadata marshal failed", "action_id", actionHex, "output_id", outputHex, "error", err)
		return cacheProgResponse{ID: req.ID, Err: "cache metadata marshal failed"}
	}
	if err := writeFileAtomic(filepath.Join(b.actDir, actionHex), metaBytes); err != nil {
		b.logger.Warn("local cache metadata write failed", "action_id", actionHex, "output_id", outputHex, "error", err)
		return cacheProgResponse{ID: req.ID, Err: "cache metadata write failed"}
	}
	if b.cfg.Plane != nil && !b.cfg.ReadOnly {
		b.uploads.enqueue(cacheUploadTask{
			actionHex: actionHex,
			outputHex: outputHex,
			objPath:   objPath,
			metaBytes: metaBytes,
		}, b.logger)
	}
	return cacheProgResponse{ID: req.ID, DiskPath: objPath}
}

func writeFileAtomic(dst string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-cas-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		return err
	}
	ok = true
	return nil
}
