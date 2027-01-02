package cacheprog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"time"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2027-01-01
const (
	defaultCacheHeaderMaxBytes     int64 = 64 * 1024
	defaultCacheBase64SlackBytes   int64 = 64
	defaultCacheMaxConcurrentConns       = 64
	defaultCacheFrameReadTimeout         = 30 * time.Second
)

var errFrameTooLarge = errors.New("cache bridge frame exceeds byte limit")

// boundedFrameReader decodes consecutive JSON frames from an io.Reader while
// capping bytes read per frame via io.LimitedReader and preserving any
// lookahead bytes buffered by json.Decoder for subsequent frames.
type boundedFrameReader struct {
	src    io.Reader
	unread []byte
}

func newBoundedFrameReader(src io.Reader) *boundedFrameReader {
	return &boundedFrameReader{src: src}
}

func (r *boundedFrameReader) Read(p []byte) (int, error) {
	if len(r.unread) > 0 {
		n := copy(p, r.unread)
		r.unread = r.unread[n:]
		if len(r.unread) == 0 {
			r.unread = nil
		}
		return n, nil
	}
	return r.src.Read(p)
}

func isJSONWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func firstNonWhitespaceIndex(b []byte) int {
	for i, c := range b {
		if !isJSONWhitespace(c) {
			return i
		}
	}
	return -1
}

// waitForNextFrame waits without an idle read deadline for the first
// non-whitespace byte of the next JSON frame, because GOCACHEPROG clients
// legitimately keep a single connection open across long compile/link/test
// steps between cache requests. It still enforces maxBytes on skipped leading
// whitespace and returns the remaining byte budget for the frame header.
func (r *boundedFrameReader) waitForNextFrame(conn net.Conn, maxBytes int64) (int64, error) {
	if maxBytes <= 0 {
		return 0, fmt.Errorf("%w: %d", errFrameTooLarge, maxBytes)
	}
	var skipped int64
	if len(r.unread) > 0 {
		if idx := firstNonWhitespaceIndex(r.unread); idx >= 0 {
			skipped += int64(idx)
			if skipped > maxBytes {
				return 0, fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
			}
			r.unread = r.unread[idx:]
			return maxBytes - skipped, nil
		}
		skipped += int64(len(r.unread))
		r.unread = nil
		if skipped > maxBytes {
			return 0, fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
		}
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return 0, err
	}
	var buf [1024]byte
	for {
		n, err := r.src.Read(buf[:])
		if n > 0 {
			if idx := firstNonWhitespaceIndex(buf[:n]); idx >= 0 {
				skipped += int64(idx)
				if skipped > maxBytes {
					return 0, fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
				}
				r.unread = append([]byte(nil), buf[idx:n]...)
				return maxBytes - skipped, nil
			}
			skipped += int64(n)
			if skipped > maxBytes {
				return 0, fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
			}
		}
		if err != nil {
			return 0, err
		}
	}
}

func (r *boundedFrameReader) decode(dst any, maxBytes int64) error {
	if maxBytes <= 0 {
		return fmt.Errorf("%w: %d", errFrameTooLarge, maxBytes)
	}
	readCap := maxBytes + 1
	if maxBytes == math.MaxInt64 {
		readCap = math.MaxInt64
	}
	lr := &io.LimitedReader{R: r, N: readCap}
	dec := json.NewDecoder(lr)
	err := dec.Decode(dst)
	if err != nil {
		if lr.N == 0 {
			return fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
		}
		return err
	}

	rem, remErr := io.ReadAll(dec.Buffered())
	consumed := readCap - lr.N
	if remErr == nil && len(rem) > 0 {
		consumed -= int64(len(rem))
		if len(r.unread) > 0 {
			r.unread = append(rem, r.unread...)
		} else {
			r.unread = rem
		}
	}
	if consumed > maxBytes {
		return fmt.Errorf("%w (%d bytes)", errFrameTooLarge, maxBytes)
	}
	return nil
}

// base64BodyFrameLimit returns the maximum JSON string frame size in bytes
// needed to encode rawSize bytes as a standard base64 JSON string plus minor
// whitespace slack.
func base64BodyFrameLimit(rawSize int64) int64 {
	if rawSize <= 0 {
		return defaultCacheBase64SlackBytes
	}
	maxGroups := int64((math.MaxInt64 - defaultCacheBase64SlackBytes) / 4)
	groups := (rawSize + 2) / 3
	if groups >= maxGroups {
		return math.MaxInt64 - 1
	}
	return groups*4 + defaultCacheBase64SlackBytes
}
