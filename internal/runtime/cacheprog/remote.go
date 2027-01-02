package cacheprog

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
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type cacheBridgeTelemetry struct {
	mu    sync.Mutex
	stats domain.AttemptCacheTelemetry
}

func (t *cacheBridgeTelemetry) snapshot() domain.AttemptCacheTelemetry {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stats
}

func (t *cacheBridgeTelemetry) recordHit(remote bool) {
	t.mu.Lock()
	t.stats.Hits++
	if remote {
		t.stats.RemoteHits++
	}
	t.mu.Unlock()
}

func (t *cacheBridgeTelemetry) recordMiss(remoteAttempted bool) {
	t.mu.Lock()
	t.stats.Misses++
	if remoteAttempted {
		t.stats.RemoteMisses++
	}
	t.mu.Unlock()
}

func (t *cacheBridgeTelemetry) recordDownload(bytesCount, latencyMS int64) {
	t.mu.Lock()
	t.stats.RemoteDownloadBytes += bytesCount
	t.stats.RemoteLatencyMS += latencyMS
	t.mu.Unlock()
}

func (t *cacheBridgeTelemetry) recordUpload(bytesCount, latencyMS int64) {
	t.mu.Lock()
	t.stats.RemoteUploadBytes += bytesCount
	t.stats.RemoteLatencyMS += latencyMS
	t.mu.Unlock()
}

type cacheUploadTask struct {
	actionHex string
	outputHex string
	objPath   string
	metaBytes []byte
}

type cacheUploadPool struct {
	ch chan cacheUploadTask
	wg sync.WaitGroup
}

func newCacheUploadPool(workers, queueSize int, handle func(cacheUploadTask)) *cacheUploadPool {
	p := &cacheUploadPool{
		ch: make(chan cacheUploadTask, queueSize),
	}
	for range workers {
		p.wg.Go(func() {
			for task := range p.ch {
				handle(task)
			}
		})
	}
	return p
}

func (p *cacheUploadPool) enqueue(task cacheUploadTask, logger *slog.Logger) {
	select {
	case p.ch <- task:
	default:
		logger.Warn("remote cache upload queue full; failing open to local disk", "action_id", task.actionHex)
	}
}

func (p *cacheUploadPool) closeAndDrain(drainTimeout time.Duration, cancel context.CancelFunc) {
	close(p.ch)
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	if drainTimeout > 0 {
		timer := time.NewTimer(drainTimeout)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
			cancel()
			<-done
		}
		return
	}
	cancel()
	<-done
}

type cacheConnTracker struct {
	mu     sync.Mutex
	closed bool
	max    int
	conns  map[net.Conn]struct{}
}

func newCacheConnTracker(maxConns int) *cacheConnTracker {
	return &cacheConnTracker{
		max:   maxConns,
		conns: make(map[net.Conn]struct{}),
	}
}

func (t *cacheConnTracker) add(c net.Conn) (added, closed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false, true
	}
	if t.max > 0 && len(t.conns) >= t.max {
		return false, false
	}
	t.conns[c] = struct{}{}
	return true, false
}

func (t *cacheConnTracker) remove(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

func (t *cacheConnTracker) closeAll() {
	t.mu.Lock()
	t.closed = true
	active := make([]net.Conn, 0, len(t.conns))
	for c := range t.conns {
		active = append(active, c)
	}
	clear(t.conns)
	t.mu.Unlock()
	for _, c := range active {
		_ = c.Close()
	}
}

func isValidHexID(s string) bool {
	if s == "" || len(s)%2 != 0 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	defaultCacheMetadataMaxBytes int64 = 64 * 1024
	defaultCacheObjectMaxBytes   int64 = 256 * 1024 * 1024
)

func (b *RemoteCacheBridge) transferTimeout() time.Duration {
	if b.cfg.TransferTimeout > 0 {
		return b.cfg.TransferTimeout
	}
	return b.cfg.RequestTimeout
}

func (b *RemoteCacheBridge) maxObjectBytes() int64 {
	if b.cfg.MaxObjectBytes > 0 {
		return b.cfg.MaxObjectBytes
	}
	return defaultCacheObjectMaxBytes
}

func (b *RemoteCacheBridge) fetchRemote(actionHex string) (cacheActionEntry, string, bool) {
	started := clock.Now()
	actKey := cacheCASActionPrefix + actionHex

	presignCtx, presignCancel := context.WithTimeout(b.connCtx, b.cfg.RequestTimeout)
	presigned, err := b.cfg.Plane.PresignCacheBatch(presignCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: actKey, Method: http.MethodGet},
	})
	presignCancel()
	if err != nil || len(presigned.Items) == 0 {
		if err != nil {
			b.logger.Warn("remote cache action presign failed; failing open to local disk", "action_id", actionHex, "error", err)
		}
		return cacheActionEntry{}, "", false
	}
	metaCtx, metaCancel := context.WithTimeout(b.connCtx, b.cfg.RequestTimeout)
	metaRaw, found, err := b.httpGet(metaCtx, presigned.Items[0], defaultCacheMetadataMaxBytes)
	metaCancel()
	if err != nil {
		b.logger.Warn("remote cache action fetch failed; failing open to local disk", "action_id", actionHex, "error", err)
		return cacheActionEntry{}, "", false
	}
	if !found {
		return cacheActionEntry{}, "", false
	}
	var entry cacheActionEntry
	if err := json.Unmarshal(metaRaw, &entry); err != nil || !isValidHexID(entry.OutputIDHex) || entry.Size < 0 {
		b.logger.Warn("remote cache action metadata malformed; failing open", "action_id", actionHex)
		return cacheActionEntry{}, "", false
	}
	downloaded := int64(len(metaRaw))
	objPath := filepath.Join(b.objDir, entry.OutputIDHex)
	if info, err := os.Stat(objPath); err != nil || info.IsDir() || info.Size() != entry.Size {
		if entry.Size > b.maxObjectBytes() {
			b.logger.Warn("remote cache object exceeds max response bytes; failing open", "output_id", entry.OutputIDHex, "size", entry.Size, "limit", b.maxObjectBytes())
			return cacheActionEntry{}, "", false
		}
		objBytes, ok := b.fetchRemoteObject(entry.OutputIDHex, entry.Size, objPath)
		if !ok {
			return cacheActionEntry{}, "", false
		}
		downloaded += int64(len(objBytes))
	}
	_ = writeFileAtomic(filepath.Join(b.actDir, actionHex), metaRaw)
	b.telemetry.recordDownload(downloaded, max(clock.Now().Sub(started).Milliseconds(), 0))
	return entry, objPath, true
}

func (b *RemoteCacheBridge) fetchRemoteObject(outputHex string, expectedSize int64, objPath string) ([]byte, bool) {
	objKey := cacheCASOutputPrefix + outputHex
	presignCtx, presignCancel := context.WithTimeout(b.connCtx, b.cfg.RequestTimeout)
	objPresigned, err := b.cfg.Plane.PresignCacheBatch(presignCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: objKey, Method: http.MethodGet},
	})
	presignCancel()
	if err != nil || len(objPresigned.Items) == 0 {
		if err != nil {
			b.logger.Warn("remote cache object presign failed; failing open", "output_id", outputHex, "error", err)
		}
		return nil, false
	}
	objCtx, objCancel := context.WithTimeout(b.connCtx, b.transferTimeout())
	objBytes, objFound, err := b.httpGet(objCtx, objPresigned.Items[0], b.maxObjectBytes())
	objCancel()
	if err != nil || !objFound {
		if err != nil {
			b.logger.Warn("remote cache object fetch failed; failing open", "output_id", outputHex, "error", err)
		}
		return nil, false
	}
	if int64(len(objBytes)) != expectedSize {
		b.logger.Warn("remote cache object size mismatch; failing open", "output_id", outputHex, "got", len(objBytes), "want", expectedSize)
		return nil, false
	}
	objSum := sha256.Sum256(objBytes)
	objSumHex := hex.EncodeToString(objSum[:])
	if !strings.EqualFold(objSumHex, outputHex) {
		b.logger.Warn("remote cache object digest mismatch; failing open", "output_id", outputHex, "got_sha256", objSumHex)
		return nil, false
	}
	if err := writeFileAtomic(objPath, objBytes); err != nil {
		b.logger.Warn("write fetched remote cache object failed; failing open", "output_id", outputHex, "error", err)
		return nil, false
	}
	return objBytes, true
}

func (b *RemoteCacheBridge) uploadRemote(task cacheUploadTask) {
	started := clock.Now()

	objBytes, err := os.ReadFile(task.objPath)
	if err != nil {
		b.logger.Warn("read local cache object for upload failed; failing open", "output_id", task.outputHex, "error", err)
		return
	}
	objSize := int64(len(objBytes))
	metaSize := int64(len(task.metaBytes))
	objSum := sha256.Sum256(objBytes)
	objSumHex := hex.EncodeToString(objSum[:])
	if !strings.EqualFold(objSumHex, task.outputHex) {
		b.logger.Warn("local cache object digest mismatch; aborting remote upload", "output_id", task.outputHex, "got_sha256", objSumHex)
		return
	}
	metaSum := sha256.Sum256(task.metaBytes)

	presignCtx, presignCancel := context.WithTimeout(b.ctx, b.cfg.RequestTimeout)
	batch, err := b.cfg.Plane.PresignCacheBatch(presignCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: cacheCASOutputPrefix + task.outputHex, Method: http.MethodPut, SHA256: objSumHex, SizeBytes: &objSize},
		{Key: cacheCASActionPrefix + task.actionHex, Method: http.MethodPut, SHA256: hex.EncodeToString(metaSum[:]), SizeBytes: &metaSize},
	})
	presignCancel()
	if err != nil || len(batch.Items) != 2 {
		if err != nil {
			b.logger.Warn("remote cache batch upload presign failed; failing open", "action_id", task.actionHex, "error", err)
		}
		return
	}
	objCtx, objCancel := context.WithTimeout(b.ctx, b.transferTimeout())
	err = b.httpPut(objCtx, batch.Items[0], objBytes)
	objCancel()
	if err != nil {
		b.logger.Warn("remote cache object upload failed; failing open", "output_id", task.outputHex, "error", err)
		return
	}
	metaCtx, metaCancel := context.WithTimeout(b.ctx, b.cfg.RequestTimeout)
	err = b.httpPut(metaCtx, batch.Items[1], task.metaBytes)
	metaCancel()
	if err != nil {
		b.logger.Warn("remote cache action upload failed; failing open", "action_id", task.actionHex, "error", err)
		return
	}
	b.telemetry.recordUpload(objSize+metaSize, max(clock.Now().Sub(started).Milliseconds(), 0))
}

func redactPresignedURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<redacted-url>"
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func sanitizeCacheTransferError(err error, rawURL string) error {
	if err == nil {
		return nil
	}
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		return &url.Error{
			Op:  urlErr.Op,
			URL: redactPresignedURL(urlErr.URL),
			Err: sanitizeCacheTransferError(urlErr.Err, rawURL),
		}
	}
	if rawURL != "" {
		msg := err.Error()
		redacted := redactPresignedURL(rawURL)
		if strings.Contains(msg, rawURL) {
			return errors.New(strings.ReplaceAll(msg, rawURL, redacted))
		}
		if parsed, parseErr := url.Parse(rawURL); parseErr == nil && parsed.RawQuery != "" && strings.Contains(msg, parsed.RawQuery) {
			return errors.New(strings.ReplaceAll(msg, parsed.RawQuery, "<redacted>"))
		}
	}
	return err
}

func (b *RemoteCacheBridge) httpGet(ctx context.Context, item PresignedCacheItem, maxBytes int64) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, item.URL, nil)
	if err != nil {
		return nil, false, fmt.Errorf("remote cache GET invalid request URL %s", redactPresignedURL(item.URL))
	}
	for k, v := range item.Headers {
		req.Header.Set(k, v)
	}
	res, err := b.client.Do(req)
	if err != nil {
		return nil, false, sanitizeCacheTransferError(err, item.URL)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, defaultCacheMetadataMaxBytes))
		return nil, false, nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, defaultCacheMetadataMaxBytes))
		return nil, false, fmt.Errorf("remote cache GET returned HTTP %d", res.StatusCode)
	}
	if maxBytes <= 0 {
		maxBytes = defaultCacheObjectMaxBytes
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil {
		return nil, false, sanitizeCacheTransferError(err, item.URL)
	}
	if int64(len(raw)) > maxBytes {
		return nil, false, fmt.Errorf("remote cache GET response exceeds %d bytes", maxBytes)
	}
	return raw, true, nil
}

func (b *RemoteCacheBridge) httpPut(ctx context.Context, item PresignedCacheItem, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, item.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("remote cache PUT invalid request URL %s", redactPresignedURL(item.URL))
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
		return sanitizeCacheTransferError(err, item.URL)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("remote cache PUT returned HTTP %d", res.StatusCode)
	}
	return nil
}
