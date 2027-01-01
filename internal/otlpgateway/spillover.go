package otlpgateway

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

const spilloverFileName = "spillover.ndjson"

// spilloverBuffer persists fan-out tasks to a bounded NDJSON file when the
// in-memory queue is saturated so telemetry survives transient downstream stalls.
type spilloverBuffer struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
	size     int64
}

func newSpilloverBuffer(dir string, maxBytes int64) (*spilloverBuffer, error) {
	cleanDir := filepath.Clean(dir)
	if err := os.MkdirAll(cleanDir, 0o700); err != nil {
		return nil, fmt.Errorf("otlpgateway: create spillover dir: %w", err)
	}
	path := filepath.Join(cleanDir, spilloverFileName)
	var size int64
	if info, err := os.Stat(path); err == nil {
		size = info.Size()
	}
	return &spilloverBuffer{
		path:     path,
		maxBytes: maxBytes,
		size:     size,
	}, nil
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

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.size+int64(len(data)) > s.maxBytes {
		return false
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return false
	}
	n, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		return false
	}
	s.size += int64(n)
	return true
}

func (s *spilloverBuffer) Drain(limit int) []workItem {
	if s == nil || limit <= 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.size == 0 {
		return nil
	}
	f, err := os.Open(s.path)
	if err != nil {
		return nil
	}
	var items []workItem
	var remaining [][]byte
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		if len(items) < limit {
			var item workItem
			if json.Unmarshal(line, &item) == nil {
				items = append(items, item)
				continue
			}
		}
		cp := make([]byte, len(line))
		copy(cp, line)
		remaining = append(remaining, cp)
	}
	_ = f.Close()

	s.rewriteLocked(remaining)
	return items
}

func (s *spilloverBuffer) rewriteLocked(lines [][]byte) {
	if len(lines) == 0 {
		_ = os.Remove(s.path)
		s.size = 0
		return
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return
	}
	var total int64
	for _, line := range lines {
		n, err := f.Write(append(line, '\n'))
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return
		}
		total += int64(n)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return
	}
	s.size = total
}

func (s *spilloverBuffer) Bytes() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}
