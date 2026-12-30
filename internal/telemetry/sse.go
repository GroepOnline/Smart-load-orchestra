package telemetry

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Config carries the Class-C telemetry knobs; zero fields fall back to
// validated defaults and every constructor rejects out-of-range values.
type Config struct {
	ShardCount          int
	PageSize            int
	ReadBatch           int
	RingCapacity        int
	SubscriberQueueSize int
	RetryDelay          time.Duration
}

func (c Config) normalized() Config {
	if c.ShardCount == 0 {
		c.ShardCount = domain.EventShardCount
	}
	if c.PageSize == 0 {
		c.PageSize = 100
	}
	if c.ReadBatch == 0 {
		c.ReadBatch = c.PageSize
	}
	if c.RingCapacity == 0 {
		c.RingCapacity = 4096
	}
	if c.SubscriberQueueSize == 0 {
		c.SubscriberQueueSize = 256
	}
	return c
}

func (c Config) validate() error {
	switch {
	case !domain.ValidEventShardCount(c.ShardCount):
		return fmt.Errorf("telemetry: shard count %d out of range [1,%d]", c.ShardCount, domain.EventShardCount)
	case c.PageSize < 1:
		return fmt.Errorf("telemetry: page size %d out of range", c.PageSize)
	case c.ReadBatch < 1:
		return fmt.Errorf("telemetry: read batch %d out of range", c.ReadBatch)
	case c.RingCapacity < 1:
		return fmt.Errorf("telemetry: ring capacity %d out of range", c.RingCapacity)
	case c.SubscriberQueueSize < 1:
		return fmt.Errorf("telemetry: subscriber queue size %d out of range", c.SubscriberQueueSize)
	case c.RetryDelay != 0 && c.RetryDelay < time.Millisecond:
		return fmt.Errorf("telemetry: retry delay must be zero or at least one millisecond, got %s", c.RetryDelay)
	}
	return nil
}

// Frame is one Server-Sent Events dispatch block.
type Frame struct {
	ID    string
	Event string
	Data  []byte
}

// SSEFormatter renders frames over the wire; the retry hint is Class-C
// configured and applied at stream open.
type SSEFormatter struct {
	retry               int64
	ringCapacity        int
	subscriberQueueSize int
}

func NewSSEFormatter(cfg Config) (*SSEFormatter, error) {
	cfg = cfg.normalized()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &SSEFormatter{
		retry:               cfg.RetryDelay.Milliseconds(),
		ringCapacity:        cfg.RingCapacity,
		subscriberQueueSize: cfg.SubscriberQueueSize,
	}, nil
}

func (f *SSEFormatter) RingCapacity() int        { return f.ringCapacity }
func (f *SSEFormatter) SubscriberQueueSize() int { return f.subscriberQueueSize }

func (f *SSEFormatter) WriteRetry(w io.Writer) error {
	if f.retry == 0 {
		return nil
	}
	_, err := fmt.Fprintf(w, "retry: %d\n\n", f.retry)
	return err
}

func (f *SSEFormatter) WriteComment(w io.Writer, text string) error {
	if strings.ContainsAny(text, "\r\n") {
		return fmt.Errorf("telemetry: SSE comment contains a newline")
	}
	_, err := fmt.Fprintf(w, ": %s\n\n", text)
	return err
}

const maxPooledSSEFrameCap = 64 * 1024

var sseFrameBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 512)
		return &buf
	},
}

func (f *SSEFormatter) WriteFrame(w io.Writer, frame Frame) error {
	bufPtr := sseFrameBufPool.Get().(*[]byte)
	raw, err := f.AppendFrame((*bufPtr)[:0], frame)
	if err != nil {
		if cap(raw) <= maxPooledSSEFrameCap {
			*bufPtr = raw[:0]
			sseFrameBufPool.Put(bufPtr)
		}
		return err
	}
	_, err = w.Write(raw)
	if cap(raw) <= maxPooledSSEFrameCap {
		*bufPtr = raw[:0]
		sseFrameBufPool.Put(bufPtr)
	}
	return err
}

func (f *SSEFormatter) AppendFrame(dst []byte, frame Frame) ([]byte, error) {
	if strings.ContainsAny(frame.ID, "\r\n\x00") {
		return nil, fmt.Errorf("telemetry: SSE id field contains a newline or NUL")
	}
	if strings.ContainsAny(frame.Event, "\r\n") {
		return nil, fmt.Errorf("telemetry: SSE event field contains a newline")
	}
	needed := len(frame.Data) + 16
	if frame.ID != "" {
		needed += len(frame.ID) + 5
	}
	if frame.Event != "" {
		needed += len(frame.Event) + 8
	}
	dst = slices.Grow(dst, needed)
	if frame.ID != "" {
		dst = append(dst, "id: "...)
		dst = append(dst, frame.ID...)
		dst = append(dst, '\n')
	}
	if frame.Event != "" {
		dst = append(dst, "event: "...)
		dst = append(dst, frame.Event...)
		dst = append(dst, '\n')
	}
	start := 0
	for i := 0; i < len(frame.Data); i++ {
		if frame.Data[i] != '\r' && frame.Data[i] != '\n' {
			continue
		}
		dst = append(dst, "data: "...)
		dst = append(dst, frame.Data[start:i]...)
		dst = append(dst, '\n')
		if frame.Data[i] == '\r' && i+1 < len(frame.Data) && frame.Data[i+1] == '\n' {
			i++
		}
		start = i + 1
	}
	dst = append(dst, "data: "...)
	dst = append(dst, frame.Data[start:]...)
	dst = append(dst, '\n', '\n')
	return dst, nil
}
