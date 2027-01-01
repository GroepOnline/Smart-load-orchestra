package telemetry

import (
	"bufio"
	"bytes"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	initialSSEClientBufBytes = 64 << 10
	maxSSEClientLineBytes    = 1 << 20
)

// SSEEvent represents one decoded Server-Sent Events dispatch block.
type SSEEvent struct {
	ID    string
	HasID bool
	Event string
	Data  []byte
	Retry time.Duration
}

// SSEReader incrementally parses Server-Sent Events from an io.Reader with a
// bounded per-line scanner buffer.
type SSEReader struct {
	scanner        *bufio.Scanner
	lastRetry      time.Duration
	lastEventID    string
	hasLastEventID bool
}

// NewSSEReader returns a bounded SSE stream reader over r.
func NewSSEReader(r io.Reader) *SSEReader {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, initialSSEClientBufBytes), maxSSEClientLineBytes)
	return &SSEReader{scanner: scanner}
}

// LastRetry returns the most recent valid retry hint parsed from the stream.
func (r *SSEReader) LastRetry() time.Duration {
	if r == nil {
		return 0
	}
	return r.lastRetry
}

// Next reads and returns the next dispatched SSE event, or io.EOF when the
// underlying stream ends cleanly.
func (r *SSEReader) Next() (SSEEvent, error) {
	var (
		ev        SSEEvent
		dataBuf   bytes.Buffer
		dataLines int
		hasEvent  bool
	)
	for r.scanner.Scan() {
		line := strings.TrimSuffix(r.scanner.Text(), "\r")
		if line == "" {
			if !hasEvent {
				continue
			}
			return r.finalizeEvent(ev, &dataBuf, dataLines), nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if r.applyLine(line, &ev, &dataBuf, &dataLines) {
			hasEvent = true
		}
	}
	if err := r.scanner.Err(); err != nil {
		return SSEEvent{}, err
	}
	if hasEvent && dataLines > 0 {
		return r.finalizeEvent(ev, &dataBuf, dataLines), nil
	}
	return SSEEvent{}, io.EOF
}

func (r *SSEReader) finalizeEvent(ev SSEEvent, dataBuf *bytes.Buffer, dataLines int) SSEEvent {
	if dataLines > 0 {
		ev.Data = append([]byte(nil), dataBuf.Bytes()...)
	}
	ev.ID = r.lastEventID
	ev.HasID = r.hasLastEventID
	ev.Retry = r.lastRetry
	return ev
}

func (r *SSEReader) applyLine(line string, ev *SSEEvent, dataBuf *bytes.Buffer, dataLines *int) bool {
	field, value, hasColon := strings.Cut(line, ":")
	if hasColon {
		value = strings.TrimPrefix(value, " ")
	}
	switch field {
	case "id":
		if strings.ContainsRune(value, '\x00') {
			return false
		}
		r.lastEventID = value
		r.hasLastEventID = true
		return true
	case "event":
		ev.Event = value
		return true
	case "data":
		if *dataLines > 0 {
			_ = dataBuf.WriteByte('\n')
		}
		_, _ = dataBuf.WriteString(value)
		*dataLines++
		return true
	case "retry":
		if ms, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && ms >= 0 && ms <= math.MaxInt64/int64(time.Millisecond) {
			r.lastRetry = time.Duration(ms) * time.Millisecond
		}
		return false
	default:
		return false
	}
}
