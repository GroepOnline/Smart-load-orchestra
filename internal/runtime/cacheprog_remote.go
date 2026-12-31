package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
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
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for task := range p.ch {
				handle(task)
			}
		}()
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
	conns  map[net.Conn]struct{}
}

func newCacheConnTracker() *cacheConnTracker {
	return &cacheConnTracker{conns: make(map[net.Conn]struct{})}
}

func (t *cacheConnTracker) add(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.conns[c] = struct{}{}
	return true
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
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func (b *RemoteCacheBridge) fetchRemote(actionHex string) (cacheActionEntry, string, bool) {
	started := clock.Now()
	reqCtx, cancel := context.WithTimeout(b.connCtx, b.cfg.RequestTimeout)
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
	if err := json.Unmarshal(metaRaw, &entry); err != nil || !isValidHexID(entry.OutputIDHex) {
		b.logger.Warn("remote cache action metadata malformed; failing open", "action_id", actionHex)
		return cacheActionEntry{}, "", false
	}
	downloaded := int64(len(metaRaw))
	objPath := filepath.Join(b.objDir, entry.OutputIDHex)
	if info, err := os.Stat(objPath); err != nil || info.IsDir() || info.Size() != entry.Size {
		objBytes, ok := b.fetchRemoteObject(reqCtx, entry.OutputIDHex, objPath)
		if !ok {
			return cacheActionEntry{}, "", false
		}
		downloaded += int64(len(objBytes))
	}
	_ = writeFileAtomic(filepath.Join(b.actDir, actionHex), metaRaw)
	b.telemetry.recordDownload(downloaded, max(clock.Now().Sub(started).Milliseconds(), 0))
	return entry, objPath, true
}

func (b *RemoteCacheBridge) fetchRemoteObject(reqCtx context.Context, outputHex, objPath string) ([]byte, bool) {
	objKey := cacheCASOutputPrefix + outputHex
	objPresigned, err := b.cfg.Plane.PresignCacheBatch(reqCtx, b.cfg.AttemptID, b.cfg.FenceToken, []CachePresignItem{
		{Key: objKey, Method: http.MethodGet},
	})
	if err != nil || len(objPresigned.Items) == 0 {
		if err != nil {
			b.logger.Warn("remote cache object presign failed; failing open", "output_id", outputHex, "error", err)
		}
		return nil, false
	}
	objBytes, objFound, err := b.httpGet(reqCtx, objPresigned.Items[0])
	if err != nil || !objFound {
		if err != nil {
			b.logger.Warn("remote cache object fetch failed; failing open", "output_id", outputHex, "error", err)
		}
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
	b.telemetry.recordUpload(objSize+metaSize, max(clock.Now().Sub(started).Milliseconds(), 0))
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
