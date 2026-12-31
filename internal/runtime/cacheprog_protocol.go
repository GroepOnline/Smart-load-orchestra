package runtime

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	cacheProgCmdGet           = "get"
	cacheProgCmdPut           = "put"
	cacheProgCmdClose         = "close"
	cacheProgStdinDrainWindow = 100 * time.Millisecond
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

func runCacheProgClient(socketPath string, stdin io.Reader, stdout io.Writer, drainWindow time.Duration) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "unix", socketPath)
	if err != nil {
		return fmt.Errorf("connect cache bridge socket: %w", err)
	}
	defer func() { _ = conn.Close() }()

	done := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(conn, stdin)
		done <- copyErr
		if uc, ok := conn.(*net.UnixConn); ok {
			_ = uc.CloseWrite()
		}
	}()

	_, readErr := io.Copy(stdout, conn)
	_ = conn.Close()

	var writeErr error
	if drainWindow > 0 {
		timer := time.NewTimer(drainWindow)
		select {
		case writeErr = <-done:
			timer.Stop()
		case <-timer.C:
			writeErr = errors.New("cache bridge closed before stdin copy finished")
		}
	} else {
		writeErr = <-done
	}
	if readErr != nil {
		if writeErr != nil {
			return errors.Join(readErr, writeErr)
		}
		return readErr
	}
	return writeErr
}
