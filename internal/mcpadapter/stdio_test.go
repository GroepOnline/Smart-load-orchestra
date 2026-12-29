package mcpadapter

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestServeStdio(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "1.0.0",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			hdr := make(http.Header)
			hdr.Set("ETag", `"rev-2"`)
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    hdr,
				Body:       []byte(`{"path":"` + req.Path + `"}`),
			}, nil
		},
	})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"whoami"}}`,
		`not-valid-json`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d response lines, want 4:\n%s", len(lines), out.String())
	}
	initResp := decodeJSONMap(t, []byte(lines[0]))
	if initResp["id"] != float64(1) {
		t.Fatalf("init id = %v, want 1", initResp["id"])
	}
	pingResp := decodeJSONMap(t, []byte(lines[1]))
	if pingResp["id"] != float64(2) {
		t.Fatalf("ping id = %v, want 2", pingResp["id"])
	}
	callResp := decodeJSONMap(t, []byte(lines[2]))
	sc := callResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["path"] != "/v1/control/whoami" || sc["etag"] != `"rev-2"` {
		t.Fatalf("unexpected whoami result: %v", sc)
	}
	parseErrResp := decodeJSONMap(t, []byte(lines[3]))
	if parseErrResp["error"].(map[string]any)["code"] != float64(codeParseError) {
		t.Fatalf("expected parse error, got %v", parseErrResp)
	}
}
