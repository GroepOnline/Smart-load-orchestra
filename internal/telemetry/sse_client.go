package telemetry

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	initialSSEClientBufBytes = 64 << 10
	maxSSEClientLineBytes    = 1 << 20
	maxSSEClientEventBytes   = 1 << 20
)

// ErrSSEEventTooLarge is returned when a single SSE event's accumulated data
// payload exceeds maxSSEClientEventBytes.
var ErrSSEEventTooLarge = errors.New("telemetry: sse event data exceeds maximum size")

// SSEEvent represents one decoded Server-Sent Events dispatch block.
type SSEEvent struct {
	ID    string
	Event string
	Data  []byte
	Retry time.Duration
}

// SSEReader incrementally parses Server-Sent Events from an io.Reader with
// bounded per-line and per-event buffers.
type SSEReader struct {
	scanner   *bufio.Scanner
	lastRetry time.Duration
}

// NewSSEReader returns a bounded SSE stream reader over r.
func NewSSEReader(r io.Reader) *SSEReader {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, initialSSEClientBufBytes), maxSSEClientLineBytes)
	scanner.Split(scanSSELines)
	return &SSEReader{scanner: scanner}
}

// scanSSELines splits SSE streams on CRLF, LF, or bare CR per the WHATWG
// EventSource specification.
func scanSSELines(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	for i, b := range data {
		if b == '\n' {
			return i + 1, data[:i], nil
		}
		if b == '\r' {
			if i+1 < len(data) {
				if data[i+1] == '\n' {
					return i + 2, data[:i], nil
				}
				return i + 1, data[:i], nil
			}
			if atEOF {
				return i + 1, data[:i], nil
			}
			return 0, nil, nil
		}
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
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
		line := r.scanner.Text()
		if line == "" {
			if !hasEvent {
				continue
			}
			return r.finalizeEvent(ev, &dataBuf, dataLines), nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		applied, err := r.applyLine(line, &ev, &dataBuf, &dataLines)
		if err != nil {
			return SSEEvent{}, err
		}
		if applied {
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
	ev.Retry = r.lastRetry
	return ev
}

func (r *SSEReader) applyLine(line string, ev *SSEEvent, dataBuf *bytes.Buffer, dataLines *int) (bool, error) {
	field, value, hasColon := strings.Cut(line, ":")
	if hasColon {
		value = strings.TrimPrefix(value, " ")
	}
	switch field {
	case "id":
		if strings.ContainsRune(value, '\x00') {
			return false, nil
		}
		ev.ID = value
		return true, nil
	case "event":
		ev.Event = value
		return true, nil
	case "data":
		extra := len(value)
		if *dataLines > 0 {
			extra++
		}
		if dataBuf.Len()+extra > maxSSEClientEventBytes {
			return false, ErrSSEEventTooLarge
		}
		if *dataLines > 0 {
			_ = dataBuf.WriteByte('\n')
		}
		_, _ = dataBuf.WriteString(value)
		*dataLines++
		return true, nil
	case "retry":
		if ms, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && ms >= 0 && ms <= math.MaxInt64/int64(time.Millisecond) {
			r.lastRetry = time.Duration(ms) * time.Millisecond
		}
		return false, nil
	default:
		return false, nil
	}
}
