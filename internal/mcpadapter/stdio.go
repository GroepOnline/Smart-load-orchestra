package mcpadapter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

const (
	defaultStdioMaxLineBytes = 4 << 20
	stdioInitialBufBytes     = 64 << 10
)

// ServeStdio runs a newline-delimited JSON-RPC 2.0 MCP session over stdin and
// stdout until EOF or context cancellation.
func (s *Server) ServeStdio(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	scanner := bufio.NewScanner(stdin)
	scanner.Buffer(make([]byte, 0, stdioInitialBufBytes), defaultStdioMaxLineBytes)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := s.handleStdioLine(ctx, line)
		if resp == nil {
			continue
		}
		if err := writeStdioMessage(stdout, resp); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			_ = writeStdioMessage(stdout, rpcError(nil, codeInvalidRequest, "message exceeds maximum stdio frame size"))
		}
		return err
	}
	return nil
}

func (s *Server) handleStdioLine(ctx context.Context, line []byte) map[string]any {
	msg, errResp := parseJSONRPCMessage(line)
	if errResp != nil {
		return errResp
	}
	method, _ := msg["method"].(string)
	if _, hasID := msg["id"]; !hasID || strings.HasPrefix(method, "notifications/") {
		return nil
	}
	return s.handleMessage(ctx, msg, s.stdioCallAuth())
}

func (s *Server) stdioCallAuth() *CallAuth {
	if !s.readOnly {
		return nil
	}
	return &CallAuth{
		Subject:       "stdio-read-only",
		Scopes:        s.scopes.Read,
		EnforceScopes: true,
	}
}

func writeStdioMessage(w io.Writer, msg map[string]any) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	_, err = w.Write(raw)
	return err
}
