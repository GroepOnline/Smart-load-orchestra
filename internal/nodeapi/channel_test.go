package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func issueTestChannelTicket(t *testing.T, h http.Handler, sysID, idemKey string) string {
	t.Helper()
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": idemKey})
	if rec.Code != http.StatusOK {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticketResp struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticketResp); err != nil {
		t.Fatal(err)
	}
	return ticketResp.Ticket
}

func dialTestNodeChannelWithTicket(t *testing.T, h http.Handler, sysID, ticket string) (*httptest.Server, *websocket.Conn) {
	t.Helper()
	srv := httptest.NewServer(h)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + ticket},
	})
	if err != nil {
		srv.Close()
		t.Fatalf("dial channel: %v", err)
	}
	return srv, conn
}

func updateTestSystemEntity(t *testing.T, env *nodeTestEnv, sysID string, edit func(*domain.System)) {
	t.Helper()
	raw, rev, err := env.entities.Load(context.Background(), domain.KindSystem, sysID)
	if err != nil {
		t.Fatal(err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatal(err)
	}
	edit(&sys)
	sys.Revision = rev + 1
	nextRaw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindSystem, nextRaw, rev); err != nil {
		t.Fatal(err)
	}
}

func TestResolveSystemPoolRejectsDecommissionedSystem(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemDecommissioned)

	if _, err := env.svc.ResolveSystemPool(context.Background(), sysID); !errors.Is(err, ErrSystemDecommissioned) {
		t.Fatalf("ResolveSystemPool(decommissioned) err=%v, want %v", err, ErrSystemDecommissioned)
	}
}

func TestOpenNodeChannelClosesOnInitialDecommissionedSystem(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	ticket := issueTestChannelTicket(t, h, sysID, "ws-init-decomm")
	updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
		sys.Status = domain.SystemDecommissioned
	})

	srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := conn.Read(ctx)
	if err == nil {
		t.Fatal("expected WebSocket close for decommissioned system")
	}
	if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
		t.Fatalf("close status=%v (err=%v), want %v", got, err, websocket.StatusGoingAway)
	}
}

func TestOpenNodeChannelClosesCleanlyOnBindingDriftOrDecommission(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, env *nodeTestEnv, sysID string)
	}{
		{
			name: "decommissioned",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
					sys.Status = domain.SystemDecommissioned
				})
			},
		},
		{
			name: "missing",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				if err := env.entities.Remove(context.Background(), domain.KindSystem, sysID, 1); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "pool_mismatch",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				nextPool := env.id(t, domain.KindPool)
				updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
					sys.PoolID = nextPool
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			_, sysID := env.createSystem(t, domain.SystemOnline)
			h := testHandler(t, env, sysID)

			ticket := issueTestChannelTicket(t, h, sysID, "ws-drift-"+tc.name)
			srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
			defer srv.Close()
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

			tc.mutate(t, env, sysID)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _, err := conn.Read(ctx)
			if err == nil {
				t.Fatalf("%s: expected WebSocket closure", tc.name)
			}
			if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
				t.Fatalf("%s: close status=%v (err=%v), want %v", tc.name, got, err, websocket.StatusGoingAway)
			}
		})
	}
}
