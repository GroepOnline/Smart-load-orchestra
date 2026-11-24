package httpclient

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"time"

	"github.com/coder/websocket"
)

const defaultClientTimeout = 30 * time.Second

var token = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)

type agentTransport struct {
	base  http.RoundTripper
	agent string
}

func (t agentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("User-Agent", t.agent)
	return t.base.RoundTrip(req)
}

func New(component, version string) (*http.Client, error) {
	if !token.MatchString(component) || !token.MatchString(version) {
		return nil, fmt.Errorf("invalid User-Agent component or version")
	}
	base := http.DefaultTransport
	if std, ok := base.(*http.Transport); ok {
		base = std.Clone()
	}
	return &http.Client{
		Timeout: defaultClientTimeout,
		Transport: agentTransport{
			base:  base,
			agent: "chefgroep-exec-" + component + "/" + version,
		},
	}, nil
}

func Dial(ctx context.Context, endpoint, component, version string) (*websocket.Conn, *http.Response, error) {
	client, err := New(component, version)
	if err != nil {
		return nil, nil, err
	}
	return websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: client})
}
