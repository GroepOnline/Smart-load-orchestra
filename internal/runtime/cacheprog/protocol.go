package cacheprog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	cacheProgCmdGet           = "get"
	cacheProgCmdPut           = "put"
	cacheProgCmdClose         = "close"
	cacheProgStdinDrainWindow = 100 * time.Millisecond
	cacheProgCloseLineMax     = 256
)

// cacheProgRequest mirrors Go's cmd/go/internal/cacheprog.ProgRequest wire
// format spoken over stdin/stdout when GOCACHEPROG is configured.
type cacheProgRequest struct {
	ID       int64  `json:"ID"`
	Command  string `json:"Command"`
	ActionID []byte `json:"ActionID,omitempty"`
	OutputID []byte `json:"OutputID,omitempty"`
	BodySize int64  `json:"BodySize,omitempty"`
}

// cacheProgResponse mirrors Go's cmd/go/internal/cacheprog.ProgResponse wire
// format spoken over stdin/stdout when GOCACHEPROG is configured.
type cacheProgResponse struct {
	ID            int64      `json:"ID"`
	Err           string     `json:"Err,omitempty"`
	KnownCommands []string   `json:"KnownCommands,omitempty"`
	Miss          bool       `json:"Miss,omitempty"`
	OutputID      []byte     `json:"OutputID,omitempty"`
	Size          int64      `json:"Size,omitempty"`
	Time          *time.Time `json:"Time,omitempty"`
	DiskPath      string     `json:"DiskPath,omitempty"`
}

// RunCacheProgCommand parses `chef-runner cacheprog --socket <path>` and
// proxies Go's GOCACHEPROG JSON-lines protocol over the per-attempt Unix
// domain socket hosted outside the sandbox by RemoteCacheBridge.
func RunCacheProgCommand(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cacheprog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	socketPath := fs.String("socket", "", "Unix domain socket path for host cache bridge")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if strings.TrimSpace(*socketPath) == "" {
		_, _ = fmt.Fprintln(stderr, "chef-runner cacheprog: --socket is required")
		return 2
	}
	if err := RunCacheProgClient(*socketPath, stdin, stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "chef-runner cacheprog: %v\n", err)
		return 1
	}
	return 0
}

// RunCacheProgClient connects to the host-side RemoteCacheBridge Unix domain
// socket and relays Go's GOCACHEPROG JSON-lines stream without holding any
// credentials or network access inside the job sandbox.
func RunCacheProgClient(socketPath string, stdin io.Reader, stdout io.Writer) error {
	return runCacheProgClient(socketPath, stdin, stdout, cacheProgStdinDrainWindow)
}

type cacheProgCloseTracker struct {
	src        io.Reader
	buf        []byte
	overflow   bool
	closeFound atomic.Bool
}

func newCacheProgCloseTracker(src io.Reader) *cacheProgCloseTracker {
	return &cacheProgCloseTracker{src: src}
}

func (t *cacheProgCloseTracker) closeSeen() bool {
	return t.closeFound.Load()
}

func (t *cacheProgCloseTracker) Read(p []byte) (int, error) {
	n, err := t.src.Read(p)
	if n > 0 && !t.closeFound.Load() {
		t.scan(p[:n])
	}
	return n, err
}

func (t *cacheProgCloseTracker) scan(chunk []byte) {
	for len(chunk) > 0 {
		nl := bytes.IndexByte(chunk, '\n')
		if nl < 0 {
			t.appendLinePart(chunk)
			t.checkLineForClose()
			return
		}
		t.appendLinePart(chunk[:nl])
		t.checkLineForClose()
		t.buf = t.buf[:0]
		t.overflow = false
		chunk = chunk[nl+1:]
	}
}

func (t *cacheProgCloseTracker) checkLineForClose() {
	if t.overflow || !bytes.Contains(t.buf, []byte(cacheProgCmdClose)) {
		return
	}
	var req cacheProgRequest
	if json.Unmarshal(t.buf, &req) == nil && req.Command == cacheProgCmdClose {
		t.closeFound.Store(true)
	}
}

func (t *cacheProgCloseTracker) appendLinePart(part []byte) {
	if t.overflow {
		return
	}
	if len(t.buf)+len(part) > cacheProgCloseLineMax {
		t.buf = t.buf[:0]
		t.overflow = true
		return
	}
	t.buf = append(t.buf, part...)
}

func cancelStdinReader(stdin io.Reader) bool {
	if d, ok := stdin.(interface{ SetReadDeadline(time.Time) error }); ok {
		if err := d.SetReadDeadline(time.Unix(1, 0)); err == nil {
			return true
		}
	}
	if c, ok := stdin.(io.Closer); ok {
		_ = c.Close()
		return true
	}
	return false
}

func waitStdinCopy(done <-chan error, stdin io.Reader, drainWindow time.Duration, closeSeen, readOK bool) error {
	if drainWindow <= 0 {
		return normalizePostCloseWriteErr(<-done, closeSeen, readOK)
	}
	timer := time.NewTimer(drainWindow)
	select {
	case writeErr := <-done:
		timer.Stop()
		return normalizePostCloseWriteErr(writeErr, closeSeen, readOK)
	case <-timer.C:
	}
	if cancelStdinReader(stdin) {
		drainErr := <-done
		if closeSeen && readOK {
			return nil
		}
		return formatUnexpectedStdinDrainErr(drainErr)
	}
	if closeSeen && readOK {
		return nil
	}
	return errCacheBridgeClosedBeforeStdin
}

var errCacheBridgeClosedBeforeStdin = errors.New("cache bridge closed before stdin copy finished")

func formatUnexpectedStdinDrainErr(drainErr error) error {
	if drainErr == nil ||
		errors.Is(drainErr, net.ErrClosed) ||
		errors.Is(drainErr, os.ErrDeadlineExceeded) ||
		errors.Is(drainErr, os.ErrClosed) ||
		errors.Is(drainErr, io.ErrClosedPipe) {
		return errCacheBridgeClosedBeforeStdin
	}
	return errors.Join(errCacheBridgeClosedBeforeStdin, drainErr)
}

func normalizePostCloseWriteErr(writeErr error, closeSeen, readOK bool) error {
	if writeErr != nil && closeSeen && readOK && errors.Is(writeErr, net.ErrClosed) {
		return nil
	}
	return writeErr
}

func runCacheProgClient(socketPath string, stdin io.Reader, stdout io.Writer, drainWindow time.Duration) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "unix", socketPath)
	if err != nil {
		return fmt.Errorf("connect cache bridge socket: %w", err)
	}
	defer func() { _ = conn.Close() }()

	tracker := newCacheProgCloseTracker(stdin)
	done := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(conn, tracker)
		done <- copyErr
		if uc, ok := conn.(*net.UnixConn); ok {
			_ = uc.CloseWrite()
		}
	}()

	_, readErr := io.Copy(stdout, conn)
	_ = conn.Close()

	writeErr := waitStdinCopy(done, stdin, drainWindow, tracker.closeSeen(), readErr == nil)
	if readErr != nil {
		if writeErr != nil {
			return errors.Join(readErr, writeErr)
		}
		return readErr
	}
	return writeErr
}
