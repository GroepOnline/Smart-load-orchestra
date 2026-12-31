package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

type goCacheProgRequest struct {
	ID       int64  `json:"ID"`
	Command  string `json:"Command"`
	ActionID []byte `json:"ActionID,omitempty"`
	OutputID []byte `json:"OutputID,omitempty"`
	ObjectID []byte `json:"ObjectID,omitempty"`
	BodySize int64  `json:"BodySize,omitempty"`
}

type goCacheProgResponse struct {
	ID            int64      `json:"ID"`
	Err           string     `json:"Err,omitempty"`
	KnownCommands []string   `json:"KnownCommands,omitempty"`
	Miss          bool       `json:"Miss,omitempty"`
	OutputID      []byte     `json:"OutputID,omitempty"`
	Size          int64      `json:"Size,omitempty"`
	Time          *time.Time `json:"Time,omitempty"`
	DiskPath      string     `json:"DiskPath,omitempty"`
}

// RunGoCacheProgClient implements the Go GOCACHEPROG stdin/stdout JSON wire
// protocol, forwarding get/put/close commands over the runner's per-attempt
// Unix domain socket so the build subprocess never sees node JWTs or storage
// credentials.
func RunGoCacheProgClient(ctx context.Context, socketPath string, stdin io.Reader, stdout io.Writer) error {
	if socketPath == "" {
		return errors.New("runtime: gocacheprog socket path is required")
	}
	var writeMu sync.Mutex
	enc := json.NewEncoder(stdout)
	writeResp := func(resp goCacheProgResponse) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return enc.Encode(resp)
	}
	if err := writeResp(goCacheProgResponse{
		ID:            0,
		KnownCommands: []string{goCacheProgCmdGet, goCacheProgCmdPut, goCacheProgCmdClose},
	}); err != nil {
		return fmt.Errorf("runtime: write gocacheprog capabilities: %w", err)
	}

	dec := json.NewDecoder(bufio.NewReader(stdin))
	for {
		var req goCacheProgRequest
		if err := dec.Decode(&req); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("runtime: decode gocacheprog request: %w", err)
		}
		var body []byte
		if req.Command == goCacheProgCmdPut && req.BodySize > 0 {
			if err := dec.Decode(&body); err != nil {
				return fmt.Errorf("runtime: decode gocacheprog put body: %w", err)
			}
		}
		resp, done := dispatchGoCacheProgRequest(ctx, socketPath, req, body)
		if err := writeResp(resp); err != nil {
			return fmt.Errorf("runtime: write gocacheprog response: %w", err)
		}
		if done {
			return nil
		}
	}
}

func dispatchGoCacheProgRequest(ctx context.Context, socketPath string, req goCacheProgRequest, body []byte) (goCacheProgResponse, bool) {
	switch req.Command {
	case goCacheProgCmdGet:
		var out bridgeGetResp
		if err := postBridgeJSON(ctx, socketPath, "/get", bridgeGetReq{ActionID: req.ActionID}, &out); err != nil {
			return goCacheProgResponse{ID: req.ID, Miss: true}, false
		}
		return goCacheProgResponse{
			ID:       req.ID,
			Miss:     out.Miss,
			OutputID: out.OutputID,
			Size:     out.Size,
			Time:     out.Time,
			DiskPath: out.DiskPath,
		}, false
	case goCacheProgCmdPut:
		outID := req.OutputID
		if len(outID) == 0 {
			outID = req.ObjectID
		}
		var out bridgePutResp
		if err := postBridgeJSON(ctx, socketPath, "/put", bridgePutReq{
			ActionID: req.ActionID,
			OutputID: outID,
			Body:     body,
		}, &out); err != nil {
			return goCacheProgResponse{ID: req.ID, Err: err.Error()}, false
		}
		return goCacheProgResponse{ID: req.ID, DiskPath: out.DiskPath, Err: out.Err}, false
	case goCacheProgCmdClose:
		_ = postBridgeJSON(ctx, socketPath, "/close", struct{}{}, nil)
		return goCacheProgResponse{ID: req.ID}, true
	default:
		return goCacheProgResponse{ID: req.ID, Err: "unsupported command: " + req.Command}, false
	}
}

func postBridgeJSON(ctx context.Context, socketPath, path string, payload, out any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(reqCtx, "unix", socketPath)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if deadline, ok := reqCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://gocacheprog"+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "close")
	if err := req.Write(conn); err != nil {
		return err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("bridge %s returned status %d", path, resp.StatusCode)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
