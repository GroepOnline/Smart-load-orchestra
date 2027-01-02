package otlpgateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	legacySpilloverFileName = "spillover.ndjson"
	segmentFilePrefix       = "segment-"
	segmentFileSuffix       = ".ndjson"
	drainOffsetFileName     = "drain.offset"
	maxSpilloverLineBytes   = 4 << 20 // 4 MiB
	spilloverReadBufBytes   = 64 * 1024
)

type drainCheckpoint struct {
	Segment string `json:"segment"`
	Offset  int64  `json:"offset"`
}

type spilloverWriter struct {
	mu         sync.Mutex
	activeFile *os.File
	activeName string
	activeSize int64
	nextSeq    uint64
}

type spilloverReader struct {
	mu      sync.Mutex
	segName string
	offset  int64
}

// spilloverBuffer persists fan-out tasks to rotated append-only NDJSON segment
// files with atomic byte-offset checkpoints so concurrent Append calls do not
// stall while Drain replays sealed segments.
type spilloverBuffer struct {
	dir             string
	maxBytes        int64
	segmentMaxBytes int64
	onCorrupt       func()

	writer spilloverWriter
	reader spilloverReader

	totalBytes   atomic.Int64
	corruptLines atomic.Int64
}

func newSpilloverBuffer(dir string, maxBytes int64) (*spilloverBuffer, error) {
	return newSegmentedSpilloverBuffer(dir, maxBytes, defaultSpilloverSegmentBytes, nil)
}

func newSegmentedSpilloverBuffer(dir string, maxBytes, segmentMaxBytes int64, onCorrupt func()) (*spilloverBuffer, error) {
	cleanDir := filepath.Clean(dir)
	if err := os.MkdirAll(cleanDir, 0o700); err != nil {
		return nil, fmt.Errorf("otlpgateway: create spillover dir: %w", err)
	}
	if segmentMaxBytes <= 0 {
		segmentMaxBytes = defaultSpilloverSegmentBytes
	}
	if maxBytes > 0 && segmentMaxBytes > maxBytes {
		segmentMaxBytes = maxBytes
	}
	s := &spilloverBuffer{
		dir:             cleanDir,
		maxBytes:        maxBytes,
		segmentMaxBytes: segmentMaxBytes,
		onCorrupt:       onCorrupt,
		writer:          spilloverWriter{nextSeq: 1},
	}
	if err := s.recoverExisting(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *spilloverBuffer) recoverExisting() error {
	s.migrateLegacyFile()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("otlpgateway: read spillover dir: %w", err)
	}
	var total int64
	var maxSeq uint64
	segments := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(s.dir, name))
			continue
		}
		seq, ok := parseSegmentSeq(name)
		if !ok {
			continue
		}
		info, statErr := entry.Info()
		if statErr != nil {
			continue
		}
		total += info.Size()
		segments[name] = struct{}{}
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	s.writer.nextSeq = maxSeq + 1
	s.totalBytes.Store(total)
	s.loadCheckpoint(segments)
	return nil
}

func (s *spilloverBuffer) migrateLegacyFile() {
	legacyPath := filepath.Join(s.dir, legacySpilloverFileName)
	info, err := os.Stat(legacyPath)
	if err != nil || info.IsDir() {
		return
	}
	if info.Size() == 0 {
		_ = os.Remove(legacyPath)
		return
	}
	target := filepath.Join(s.dir, formatSegmentName(1))
	if _, statErr := os.Stat(target); errors.Is(statErr, os.ErrNotExist) {
		_ = os.Rename(legacyPath, target)
	}
}

func (s *spilloverBuffer) loadCheckpoint(segments map[string]struct{}) {
	raw, err := os.ReadFile(filepath.Join(s.dir, drainOffsetFileName)) //nolint:gosec // bounded spillover directory
	if err != nil {
		return
	}
	var cp drainCheckpoint
	if json.Unmarshal(raw, &cp) != nil || cp.Offset < 0 {
		_ = os.Remove(filepath.Join(s.dir, drainOffsetFileName))
		return
	}
	if _, exists := segments[cp.Segment]; !exists {
		_ = os.Remove(filepath.Join(s.dir, drainOffsetFileName))
		return
	}
	s.reader.segName = cp.Segment
	s.reader.offset = cp.Offset
}

func (s *spilloverBuffer) Append(item workItem) bool {
	if s == nil {
		return false
	}
	data, err := json.Marshal(item)
	if err != nil {
		return false
	}
	data = append(data, '\n')
	need := int64(len(data))
	if need > s.maxBytes {
		return false
	}

	s.writer.mu.Lock()
	defer s.writer.mu.Unlock()
	if s.totalBytes.Load()+need > s.maxBytes {
		return false
	}
	if s.writer.activeFile != nil && s.writer.activeSize > 0 && s.writer.activeSize+need > s.segmentMaxBytes {
		s.sealActiveLocked()
	}
	if err := s.ensureActiveLocked(); err != nil {
		return false
	}
	n, err := s.writer.activeFile.Write(data)
	if err != nil {
		return false
	}
	s.writer.activeSize += int64(n)
	s.totalBytes.Add(int64(n))
	return true
}

func (s *spilloverBuffer) ensureActiveLocked() error {
	if s.writer.activeFile != nil {
		return nil
	}
	name := formatSegmentName(s.writer.nextSeq)
	s.writer.nextSeq++
	path := filepath.Join(s.dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // bounded spillover directory
	if err != nil {
		return err
	}
	s.writer.activeFile = f
	s.writer.activeName = name
	s.writer.activeSize = 0
	return nil
}

func (s *spilloverBuffer) sealActiveLocked() {
	if s.writer.activeFile != nil {
		_ = s.writer.activeFile.Close()
		s.writer.activeFile = nil
	}
	s.writer.activeName = ""
	s.writer.activeSize = 0
}

// Drain reads up to limit valid workItems from sealed spillover segments in
// FIFO order, persisting atomic byte offsets and deleting completed segments.
// Concurrent Append calls are never blocked during Drain disk I/O or decoding.
func (s *spilloverBuffer) Drain(limit int) []workItem {
	if s == nil || limit <= 0 {
		return nil
	}
	s.reader.mu.Lock()
	defer s.reader.mu.Unlock()

	var items []workItem
	for len(items) < limit {
		segName, ok := s.nextSealedSegment()
		if !ok {
			break
		}
		batch, done := s.drainSegment(segName, limit-len(items))
		items = append(items, batch...)
		if !done {
			break
		}
	}
	return items
}

func (s *spilloverBuffer) nextSealedSegment() (string, bool) {
	if seg, ok := s.oldestSealedSegment(); ok {
		return seg, true
	}
	s.writer.mu.Lock()
	if s.writer.activeSize > 0 {
		s.sealActiveLocked()
	}
	s.writer.mu.Unlock()
	return s.oldestSealedSegment()
}

func (s *spilloverBuffer) oldestSealedSegment() (string, bool) {
	s.writer.mu.Lock()
	activeName := s.writer.activeName
	s.writer.mu.Unlock()

	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return "", false
	}
	var sealed []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == activeName {
			continue
		}
		if _, ok := parseSegmentSeq(name); ok {
			sealed = append(sealed, name)
		}
	}
	if len(sealed) == 0 {
		return "", false
	}
	slices.Sort(sealed)
	return sealed[0], true
}

func (s *spilloverBuffer) drainSegment(segName string, limit int) ([]workItem, bool) {
	segPath := filepath.Join(s.dir, segName)
	f, err := os.Open(segPath) //nolint:gosec // bounded spillover directory
	if err != nil {
		return nil, false
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false
	}
	segSize := info.Size()
	offset := int64(0)
	if s.reader.segName == segName && s.reader.offset > 0 && s.reader.offset <= segSize {
		offset = s.reader.offset
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			_ = f.Close()
			return nil, false
		}
	}

	items, newOffset, eofReached, readErr := s.scanSegment(f, offset, limit)
	_ = f.Close()

	if readErr != nil {
		if newOffset > offset {
			s.saveCheckpoint(segName, newOffset)
		}
		return items, false
	}
	if eofReached || newOffset >= segSize {
		s.finishSegment(segName, segPath, segSize)
		return items, true
	}
	s.saveCheckpoint(segName, newOffset)
	return items, false
}

func (s *spilloverBuffer) scanSegment(r io.Reader, startOffset int64, limit int) ([]workItem, int64, bool, error) {
	br := bufio.NewReaderSize(r, spilloverReadBufBytes)
	offset := startOffset
	var items []workItem

	for len(items) < limit {
		line, n, oversized, err := readBoundedLine(br, maxSpilloverLineBytes)
		offset += n
		if err != nil && !errors.Is(err, io.EOF) {
			return items, offset, false, err
		}
		if n == 0 && errors.Is(err, io.EOF) {
			return items, offset, true, nil
		}
		if oversized {
			s.recordCorruptLine()
		} else if len(line) > 0 {
			if item, ok := decodeWorkItem(line); ok {
				items = append(items, item)
			} else {
				s.recordCorruptLine()
			}
		}
		if errors.Is(err, io.EOF) {
			return items, offset, true, nil
		}
	}
	return items, offset, false, nil
}

func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, int64, bool, error) {
	var buf []byte
	var total int64
	oversized := false

	for {
		frag, err := r.ReadSlice('\n')
		total += int64(len(frag))
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else if len(frag) > 0 {
				buf = append(buf, frag...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, total, oversized, err
		}
		return bytes.TrimRight(buf, "\r\n"), total, oversized, err
	}
}

func decodeWorkItem(line []byte) (workItem, bool) {
	var item workItem
	if json.Unmarshal(line, &item) != nil {
		return workItem{}, false
	}
	switch item.Kind {
	case workKindLog, workKindTrace, workKindEvent:
		return item, true
	default:
		return workItem{}, false
	}
}

func (s *spilloverBuffer) recordCorruptLine() {
	s.corruptLines.Add(1)
	if s.onCorrupt != nil {
		s.onCorrupt()
	}
}

func (s *spilloverBuffer) finishSegment(segName, segPath string, segSize int64) {
	_ = os.Remove(segPath)
	if s.reader.segName == segName {
		_ = os.Remove(filepath.Join(s.dir, drainOffsetFileName))
		s.reader.segName = ""
		s.reader.offset = 0
	}
	for {
		cur := s.totalBytes.Load()
		next := cur - segSize
		if next < 0 {
			next = 0
		}
		if s.totalBytes.CompareAndSwap(cur, next) {
			break
		}
	}
}

func (s *spilloverBuffer) saveCheckpoint(segName string, offset int64) {
	s.reader.segName = segName
	s.reader.offset = offset
	raw, err := json.Marshal(drainCheckpoint{Segment: segName, Offset: offset})
	if err != nil {
		return
	}
	tmp, err := os.CreateTemp(s.dir, "drain.offset.*.tmp")
	if err != nil {
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return
	}
	if err := os.Rename(tmpPath, filepath.Join(s.dir, drainOffsetFileName)); err != nil {
		_ = os.Remove(tmpPath)
	}
}

func (s *spilloverBuffer) Bytes() int64 {
	if s == nil {
		return 0
	}
	return s.totalBytes.Load()
}

func (s *spilloverBuffer) CorruptCount() int64 {
	if s == nil {
		return 0
	}
	return s.corruptLines.Load()
}

func (s *spilloverBuffer) Close() {
	if s == nil {
		return
	}
	s.writer.mu.Lock()
	s.sealActiveLocked()
	s.writer.mu.Unlock()
}

func formatSegmentName(seq uint64) string {
	return fmt.Sprintf("%s%016d%s", segmentFilePrefix, seq, segmentFileSuffix)
}

func parseSegmentSeq(name string) (uint64, bool) {
	if !strings.HasPrefix(name, segmentFilePrefix) || !strings.HasSuffix(name, segmentFileSuffix) {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, segmentFilePrefix), segmentFileSuffix)
	if len(raw) == 0 {
		return 0, false
	}
	seq, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || seq == 0 {
		return 0, false
	}
	return seq, true
}
