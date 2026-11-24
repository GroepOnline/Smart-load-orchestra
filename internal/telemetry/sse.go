package telemetry

import (
	"fmt"
	"io"
	"strings"
)

// Frame is one Server-Sent Events dispatch block.
type Frame struct {
	ID    string
	Event string
	Data  []byte
}

// SSEFormatter renders frames over the wire; the retry hint is Class-C
// configured and applied at stream open.
type SSEFormatter struct {
	retry int64
}

func NewSSEFormatter(cfg Config) (*SSEFormatter, error) {
	cfg = cfg.normalized()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &SSEFormatter{retry: cfg.RetryDelay.Milliseconds()}, nil
}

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

func (f *SSEFormatter) WriteFrame(w io.Writer, frame Frame) error {
	raw, err := f.AppendFrame(nil, frame)
	if err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

func (f *SSEFormatter) AppendFrame(dst []byte, frame Frame) ([]byte, error) {
	if strings.ContainsAny(frame.ID, "\r\n\x00") {
		return nil, fmt.Errorf("telemetry: SSE id field contains a newline or NUL")
	}
	if strings.ContainsAny(frame.Event, "\r\n") {
		return nil, fmt.Errorf("telemetry: SSE event field contains a newline")
	}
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
	for _, line := range splitLines(frame.Data) {
		dst = append(dst, "data: "...)
		dst = append(dst, line...)
		dst = append(dst, '\n')
	}
	return append(dst, '\n'), nil
}

// WritePage emits every merged event; each frame's id is the encoded resume
// cursor so a reconnecting client resumes exactly after the last seen event.
func (f *SSEFormatter) WritePage(w io.Writer, page ReplayPage) error {
	if len(page.Resume) != len(page.Events) {
		return fmt.Errorf("telemetry: expected one resume cursor per event")
	}
	for i, ev := range page.Events {
		frame := Frame{ID: page.Resume[i].Encode(), Event: ev.Type, Data: ev.Data}
		if err := f.WriteFrame(w, frame); err != nil {
			return err
		}
	}
	return nil
}

func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i := 0; i < len(data); i++ {
		if data[i] != '\r' && data[i] != '\n' {
			continue
		}
		lines = append(lines, data[start:i])
		if data[i] == '\r' && i+1 < len(data) && data[i+1] == '\n' {
			i++
		}
		start = i + 1
	}
	return append(lines, data[start:])
}
