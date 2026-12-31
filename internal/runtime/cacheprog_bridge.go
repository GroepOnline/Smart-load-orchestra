package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	LocalDir             string
	AttemptID            string
	FenceToken           int64
	Plane                AttemptCachePresignPlane
	HTTPClient           doer
	Version              string
	RequestTimeout       time.Duration
	MaxConcurrentUploads int
	UploadQueueSize      int
	Logger               *slog.Logger
}

type cacheActionEntry struct {
	OutputIDHex  string `json:"output_id"`
	Size         int64  `json:"size"`
	TimeUnixNano int64  `json:"time_unix_nano"`
}

type cacheUploadTask struct {
	actionHex string
	outputHex string
	objPath   string
	metaBytes []byte
}

// RemoteCacheBridge serves Go's GOCACHEPROG protocol over a per-attempt Unix
// domain socket outside the sandbox. Lookups check local disk first before
// fetching from the presigned remote CAS, remote uploads are bounded in
// concurrency with explicit per-request timeouts, and all remote errors fail
// open to local disk so builds never break on remote cache outages.
type RemoteCacheBridge struct {
	cfg       RemoteCacheBridgeConfig
	actDir    string
	objDir    string
	client    doer
	logger    *slog.Logger
	listener  net.Listener
	ctx       context.Context
	cancel    context.CancelFunc
	uploadCh  chan cacheUploadTask
	uploadWG  sync.WaitGroup
	connWG    sync.WaitGroup
	closeOnce sync.Once

	hits                atomic.Int64
	misses              atomic.Int64
	remoteHits          atomic.Int64
	remoteMisses        atomic.Int64
	remoteDownloadBytes atomic.Int64
	remoteUploadBytes   atomic.Int64
	remoteLatencyMS     atomic.Int64
}

// StartRemoteCacheBridge validates cfg, initializes the local CAS directories,
// starts bounded remote upload workers, and listens on cfg.SocketPath.
func StartRemoteCacheBridge(parent context.Context, cfg RemoteCacheBridgeConfig) (*RemoteCacheBridge, error) {
	if strings.TrimSpace(cfg.SocketPath) == "" || strings.TrimSpace(cfg.LocalDir) == "" {
		return nil, errors.New("runtime: cache bridge requires socket_path and local_dir")
	}
	if cfg.RequestTimeout <= 0 {
		return nil, errors.New("runtime: cache bridge request timeout must be positive")
	}
	if cfg.MaxConcurrentUploads < 1 {
		return nil, errors.New("runtime: cache bridge max concurrent uploads must be >= 1")
	}
	if cfg.UploadQueueSize < 1 {
		return nil, errors.New("runtime: cache bridge upload queue size must be >= 1")
	}
	actDir := filepath.Join(cfg.LocalDir, cacheLocalCASDirName, cacheLocalActSubdir)
	objDir := filepath.Join(cfg.LocalDir, cacheLocalCASDirName, cacheLocalObjSubdir)
	for _, dir := range []string{actDir, objDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("runtime: create local cache dir: %w", err)
		}
	}
	client := cfg.HTTPClient
	if client == nil {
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
		client = hc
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
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(parent)
	b := &RemoteCacheBridge{
		cfg:      cfg,
		actDir:   actDir,
		objDir:   objDir,
		client:   client,
		logger:   logger,
		listener: ln,
		ctx:      ctx,
		cancel:   cancel,
		uploadCh: make(chan cacheUploadTask, cfg.UploadQueueSize),
	}
	for range cfg.MaxConcurrentUploads {
		b.uploadWG.Add(1)
		go b.uploadWorker()
	}
	b.connWG.Add(1)
	go b.acceptLoop()
	return b, nil
}

// SocketPath returns the Unix domain socket path for GOCACHEPROG clients.
func (b *RemoteCacheBridge) SocketPath() string { return b.cfg.SocketPath }

// Telemetry returns a snapshot of the accumulated cache hit/miss and remote
// transfer counters for this attempt.
func (b *RemoteCacheBridge) Telemetry() domain.AttemptCacheTelemetry {
	return domain.AttemptCacheTelemetry{
		Hits:                b.hits.Load(),
		Misses:              b.misses.Load(),
		RemoteHits:          b.remoteHits.Load(),
		RemoteMisses:        b.remoteMisses.Load(),
		RemoteDownloadBytes: b.remoteDownloadBytes.Load(),
		RemoteUploadBytes:   b.remoteUploadBytes.Load(),
		RemoteLatencyMS:     b.remoteLatencyMS.Load(),
	}
}

// Close stops accepting new GOCACHEPROG connections, drains queued remote
// uploads up to drainTimeout, removes the socket file, and returns the final
// telemetry snapshot.
func (b *RemoteCacheBridge) Close(drainTimeout time.Duration) domain.AttemptCacheTelemetry {
	b.closeOnce.Do(func() {
		_ = b.listener.Close()
		b.connWG.Wait()
		close(b.uploadCh)
		done := make(chan struct{})
		go func() {
			b.uploadWG.Wait()
			close(done)
		}()
		if drainTimeout > 0 {
			timer := time.NewTimer(drainTimeout)
			select {
			case <-done:
				timer.Stop()
			case <-timer.C:
				b.cancel()
				<-done
			}
		} else {
			b.cancel()
			<-done
		}
		b.cancel()
		_ = os.Remove(b.cfg.SocketPath)
	})
	return b.Telemetry()
}

func (b *RemoteCacheBridge) acceptLoop() {
	defer b.connWG.Done()
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return
		}
		b.connWG.Add(1)
		go func(c net.Conn) {
			defer b.connWG.Done()
			defer func() { _ = c.Close() }()
			b.serveConn(c)
		}(conn)
	}
}

func (b *RemoteCacheBridge) serveConn(conn net.Conn) {
	dec := json.NewDecoder(conn)
	enc := json.NewEncoder(conn)
	if err := enc.Encode(cacheProgResponse{
		ID:            0,
		KnownCommands: []string{cacheProgCmdGet, cacheProgCmdPut, cacheProgCmdClose},
	}); err != nil {
		return
	}
	for {
		var req cacheProgRequest
		if err := dec.Decode(&req); err != nil {
			return
		}
		var resp cacheProgResponse
		switch req.Command {
		case cacheProgCmdGet:
			resp = b.handleGet(req)
		case cacheProgCmdPut:
			var body []byte
			if req.BodySize > 0 {
				if err := dec.Decode(&body); err != nil {
					resp = cacheProgResponse{ID: req.ID, Err: err.Error()}
					_ = enc.Encode(resp)
					return
				}
			}
			resp = b.handlePut(req, body)
		case cacheProgCmdClose:
			_ = enc.Encode(cacheProgResponse{ID: req.ID})
			return
		default:
			resp = cacheProgResponse{ID: req.ID, Err: fmt.Sprintf("unknown command %q", req.Command)}
		}
		if err := enc.Encode(resp); err != nil {
			return
		}
	}
}

func (b *RemoteCacheBridge) handleGet(req cacheProgRequest) cacheProgResponse {
	actionHex := hex.EncodeToString(req.ActionID)
	if actionHex == "" {
		return cacheProgResponse{ID: req.ID, Miss: true}
	}
	if entry, objPath, ok := b.lookupLocal(actionHex); ok {
		b.hits.Add(1)
		return b.hitResponse(req.ID, entry, objPath)
	}
	if b.cfg.Plane != nil {
		if entry, objPath, ok := b.fetchRemote(actionHex); ok {
			b.hits.Add(1)
			b.remoteHits.Add(1)
			return b.hitResponse(req.ID, entry, objPath)
		}
		b.remoteMisses.Add(1)
	}
	b.misses.Add(1)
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
	if err := json.Unmarshal(raw, &entry); err != nil || entry.OutputIDHex == "" {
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
	objPath := filepath.Join(b.objDir, outputHex)
	if info, err := os.Stat(objPath); err != nil || info.Size() != int64(len(body)) {
		if err := writeFileAtomic(objPath, body); err != nil {
			return cacheProgResponse{ID: req.ID, Err: err.Error()}
		}
	}
	entry := cacheActionEntry{
		OutputIDHex:  outputHex,
		Size:         int64(len(body)),
		TimeUnixNano: clock.Now().UTC().UnixNano(),
	}
	metaBytes, err := json.Marshal(entry)
	if err != nil {
		return cacheProgResponse{ID: req.ID, Err: err.Error()}
	}
	if err := writeFileAtomic(filepath.Join(b.actDir, actionHex), metaBytes); err != nil {
		return cacheProgResponse{ID: req.ID, Err: err.Error()}
	}
	if b.cfg.Plane != nil {
		select {
		case b.uploadCh <- cacheUploadTask{
			actionHex: actionHex,
			outputHex: outputHex,
			objPath:   objPath,
			metaBytes: metaBytes,
		}:
		default:
			b.logger.Warn("remote cache upload queue full; failing open to local disk", "action_id", actionHex)
		}
	}
	return cacheProgResponse{ID: req.ID, DiskPath: objPath}
}

func (b *RemoteCacheBridge) fetchRemote(actionHex string) (cacheActionEntry, string, bool) {
	started := clock.Now()
	reqCtx, cancel := context.WithTimeout(b.ctx, b.cfg.RequestTimeout)
	defer cancel()

	actKey := cacheCASActionPrefix + actionHex
	presigned, err := b.cfg.Plane.PresignCacheBatch(reqCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: actKey, Method: http.MethodGet},
	})
	if err != nil || len(presigned.Items) == 0 {
		if err != nil {
			b.logger.Warn("remote cache action presign failed; failing open to local disk", "action_id", actionHex, "error", err)
		}
		return cacheActionEntry{}, "", false
	}
	metaRaw, found, err := b.httpGet(reqCtx, presigned.Items[0])
	if err != nil {
		b.logger.Warn("remote cache action fetch failed; failing open to local disk", "action_id", actionHex, "error", err)
		return cacheActionEntry{}, "", false
	}
	if !found {
		return cacheActionEntry{}, "", false
	}
	var entry cacheActionEntry
	if err := json.Unmarshal(metaRaw, &entry); err != nil || entry.OutputIDHex == "" {
		b.logger.Warn("remote cache action metadata malformed; failing open", "action_id", actionHex)
		return cacheActionEntry{}, "", false
	}
	objPath := filepath.Join(b.objDir, entry.OutputIDHex)
	if info, err := os.Stat(objPath); err != nil || info.IsDir() || info.Size() != entry.Size {
		objKey := cacheCASOutputPrefix + entry.OutputIDHex
		objPresigned, err := b.cfg.Plane.PresignCacheBatch(reqCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
			{Key: objKey, Method: http.MethodGet},
		})
		if err != nil || len(objPresigned.Items) == 0 {
			if err != nil {
				b.logger.Warn("remote cache object presign failed; failing open", "output_id", entry.OutputIDHex, "error", err)
			}
			return cacheActionEntry{}, "", false
		}
		objBytes, objFound, err := b.httpGet(reqCtx, objPresigned.Items[0])
		if err != nil || !objFound {
			if err != nil {
				b.logger.Warn("remote cache object fetch failed; failing open", "output_id", entry.OutputIDHex, "error", err)
			}
			return cacheActionEntry{}, "", false
		}
		if err := writeFileAtomic(objPath, objBytes); err != nil {
			b.logger.Warn("write fetched remote cache object failed; failing open", "output_id", entry.OutputIDHex, "error", err)
			return cacheActionEntry{}, "", false
		}
		b.remoteDownloadBytes.Add(int64(len(objBytes)))
	}
	_ = writeFileAtomic(filepath.Join(b.actDir, actionHex), metaRaw)
	b.remoteDownloadBytes.Add(int64(len(metaRaw)))
	b.remoteLatencyMS.Add(max(clock.Now().Sub(started).Milliseconds(), 0))
	return entry, objPath, true
}

func (b *RemoteCacheBridge) uploadWorker() {
	defer b.uploadWG.Done()
	for task := range b.uploadCh {
		b.uploadRemote(task)
	}
}

func (b *RemoteCacheBridge) uploadRemote(task cacheUploadTask) {
	started := clock.Now()
	reqCtx, cancel := context.WithTimeout(b.ctx, b.cfg.RequestTimeout)
	defer cancel()

	objBytes, err := os.ReadFile(task.objPath) //nolint:gosec // local cache object file path
	if err != nil {
		b.logger.Warn("read local cache object for upload failed; failing open", "output_id", task.outputHex, "error", err)
		return
	}
	objSize := int64(len(objBytes))
	metaSize := int64(len(task.metaBytes))
	objSum := sha256.Sum256(objBytes)
	metaSum := sha256.Sum256(task.metaBytes)

	batch, err := b.cfg.Plane.PresignCacheBatch(reqCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: cacheCASOutputPrefix + task.outputHex, Method: http.MethodPut, SHA256: hex.EncodeToString(objSum[:]), SizeBytes: &objSize},
		{Key: cacheCASActionPrefix + task.actionHex, Method: http.MethodPut, SHA256: hex.EncodeToString(metaSum[:]), SizeBytes: &metaSize},
	})
	if err != nil || len(batch.Items) != 2 {
		if err != nil {
			b.logger.Warn("remote cache batch upload presign failed; failing open", "action_id", task.actionHex, "error", err)
		}
		return
	}
	if err := b.httpPut(reqCtx, batch.Items[0], objBytes); err != nil {
		b.logger.Warn("remote cache object upload failed; failing open", "output_id", task.outputHex, "error", err)
		return
	}
	if err := b.httpPut(reqCtx, batch.Items[1], task.metaBytes); err != nil {
		b.logger.Warn("remote cache action upload failed; failing open", "action_id", task.actionHex, "error", err)
		return
	}
	b.remoteUploadBytes.Add(objSize + metaSize)
	b.remoteLatencyMS.Add(max(clock.Now().Sub(started).Milliseconds(), 0))
}

func (b *RemoteCacheBridge) httpGet(ctx context.Context, item PresignedCacheItem) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, item.URL, nil)
	if err != nil {
		return nil, false, err
	}
	for k, v := range item.Headers {
		req.Header.Set(k, v)
	}
	res, err := b.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil, false, nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil, false, fmt.Errorf("remote cache GET returned HTTP %d", res.StatusCode)
	}
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, false, err
	}
	return raw, true, nil
}

func (b *RemoteCacheBridge) httpPut(ctx context.Context, item PresignedCacheItem, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, item.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(body))
	for k, v := range item.Headers {
		if strings.EqualFold(k, "Content-Length") {
			continue
		}
		req.Header.Set(k, v)
	}
	res, err := b.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("remote cache PUT returned HTTP %d", res.StatusCode)
	}
	return nil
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
