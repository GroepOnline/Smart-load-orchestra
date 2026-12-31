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
	"net/http"
	"os"
	"strings"
)

func (b *GoCacheBridge) getRemote(ctx context.Context, actionHex string) (cacheActionEntry, string, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, b.requestTimeout)
	defer cancel()
	started := b.now()
	presigned, err := b.plane.PresignCacheBatch(reqCtx, b.attemptID, b.fenceToken, CachePresignBatchRequest{
		Items: []CachePresignItem{{Key: remoteActionKey(actionHex), Method: http.MethodGet}},
	})
	if err != nil {
		b.logger.Warn("remote cache presign GET action failed", "attempt_id", b.attemptID, "action", actionHex, "error", err)
		return cacheActionEntry{}, "", false
	}
	metaBytes, found, err := b.httpGet(reqCtx, presigned.Items[0].URL, defaultCacheBridgeMaxActionMetaLen)
	b.remoteTransferMs.Add(max(0, b.now().Sub(started).Milliseconds()))
	if err != nil {
		b.logger.Warn("remote cache GET action failed", "attempt_id", b.attemptID, "action", actionHex, "error", err)
		return cacheActionEntry{}, "", false
	}
	if !found {
		return cacheActionEntry{}, "", false
	}
	b.remoteDownloadBytes.Add(int64(len(metaBytes)))
	var entry cacheActionEntry
	if err := json.Unmarshal(metaBytes, &entry); err != nil || !validHexID(entry.OutputID) || entry.Size < 0 {
		return cacheActionEntry{}, "", false
	}
	outPath := b.outputFilePath(entry.OutputID)
	if info, statErr := os.Stat(outPath); statErr != nil || info.Size() != entry.Size {
		if !b.fetchRemoteOutput(reqCtx, entry.OutputID, entry.Size, outPath) {
			return cacheActionEntry{}, "", false
		}
	}
	_ = b.writeFileAtomic(b.actionFilePath(actionHex), metaBytes)
	return entry, outPath, true
}

func (b *GoCacheBridge) fetchRemoteOutput(ctx context.Context, outputHex string, expectedSize int64, dstPath string) bool {
	started := b.now()
	presigned, err := b.plane.PresignCacheBatch(ctx, b.attemptID, b.fenceToken, CachePresignBatchRequest{
		Items: []CachePresignItem{{Key: remoteOutputKey(outputHex), Method: http.MethodGet}},
	})
	if err != nil {
		b.logger.Warn("remote cache presign GET output failed", "attempt_id", b.attemptID, "output", outputHex, "error", err)
		return false
	}
	body, found, err := b.httpGet(ctx, presigned.Items[0].URL, max(expectedSize+1, 1))
	b.remoteTransferMs.Add(max(0, b.now().Sub(started).Milliseconds()))
	if err != nil || !found || int64(len(body)) != expectedSize {
		if err != nil {
			b.logger.Warn("remote cache GET output failed", "attempt_id", b.attemptID, "output", outputHex, "error", err)
		}
		return false
	}
	b.remoteDownloadBytes.Add(int64(len(body)))
	if err := b.writeFileAtomic(dstPath, body); err != nil {
		b.logger.Warn("remote cache write local output failed", "attempt_id", b.attemptID, "output", outputHex, "error", err)
		return false
	}
	return true
}

func (b *GoCacheBridge) scheduleRemoteUpload(actionHex, outputHex string, body, metaBytes []byte) {
	if b.plane == nil {
		return
	}
	bodyCopy := append([]byte(nil), body...)
	metaCopy := append([]byte(nil), metaBytes...)
	select {
	case b.uploadSem <- struct{}{}:
	default:
		b.logger.Warn("remote cache upload concurrency limit reached; skipping remote put", "attempt_id", b.attemptID, "action", actionHex)
		return
	}
	b.uploadWG.Add(1)
	go func() {
		defer b.uploadWG.Done()
		defer func() { <-b.uploadSem }()
		b.uploadRemote(actionHex, outputHex, bodyCopy, metaCopy)
	}()
}

func (b *GoCacheBridge) uploadRemote(actionHex, outputHex string, body, metaBytes []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), b.requestTimeout)
	defer cancel()
	outSum := sha256.Sum256(body)
	metaSum := sha256.Sum256(metaBytes)
	outLen := int64(len(body))
	metaLen := int64(len(metaBytes))
	started := b.now()
	presigned, err := b.plane.PresignCacheBatch(ctx, b.attemptID, b.fenceToken, CachePresignBatchRequest{
		Items: []CachePresignItem{
			{Key: remoteOutputKey(outputHex), Method: http.MethodPut, SHA256: hex.EncodeToString(outSum[:]), SizeBytes: &outLen},
			{Key: remoteActionKey(actionHex), Method: http.MethodPut, SHA256: hex.EncodeToString(metaSum[:]), SizeBytes: &metaLen},
		},
	})
	if err != nil {
		b.logger.Warn("remote cache presign PUT failed", "attempt_id", b.attemptID, "action", actionHex, "error", err)
		return
	}
	if err := b.httpPut(ctx, presigned.Items[0].URL, presigned.Items[0].Headers, body); err != nil {
		b.logger.Warn("remote cache PUT output failed", "attempt_id", b.attemptID, "output", outputHex, "error", err)
		return
	}
	if err := b.httpPut(ctx, presigned.Items[1].URL, presigned.Items[1].Headers, metaBytes); err != nil {
		b.logger.Warn("remote cache PUT action failed", "attempt_id", b.attemptID, "action", actionHex, "error", err)
		return
	}
	b.remoteUploadBytes.Add(outLen + metaLen)
	b.remoteTransferMs.Add(max(0, b.now().Sub(started).Milliseconds()))
}

func (b *GoCacheBridge) httpGet(ctx context.Context, rawURL string, maxBytes int64) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, false, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > maxBytes {
		return nil, false, errors.New("remote cache object exceeded size limit")
	}
	return data, true, nil
}

func (b *GoCacheBridge) httpPut(ctx context.Context, rawURL string, headers map[string]string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, rawURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(body))
	for k, v := range headers {
		if strings.EqualFold(k, "Content-Length") {
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}
