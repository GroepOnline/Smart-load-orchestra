package control

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

type jobGraphStubService struct {
	lastID   string
	lastOpts controlsvc.JobGraphOptions
	result   controlsvc.JobGraph
	err      error
}

func (s *jobGraphStubService) CreateJobBatch(context.Context, controlsvc.MutateOptions, controlsvc.JobBatchRequest) (controlsvc.JobBatchResult, error) {
	return controlsvc.JobBatchResult{}, nil
}

func (s *jobGraphStubService) RetryJobSubgraph(context.Context, controlsvc.MutateOptions, string, ...controlsvc.RetryJobOverrides) (controlsvc.RetrySubgraphResult, error) {
	return controlsvc.RetrySubgraphResult{}, nil
}

func (s *jobGraphStubService) GetJobGraph(_ context.Context, jobID string, opts controlsvc.JobGraphOptions) (controlsvc.JobGraph, error) {
	s.lastID = jobID
	s.lastOpts = opts
	if s.err != nil {
		return controlsvc.JobGraph{}, s.err
	}
	return s.result, nil
}

type staticTokenAuthenticator struct {
	principals map[string]*auth.Principal
}

func (a staticTokenAuthenticator) Authenticate(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
	if p, ok := a.principals[token]; ok {
		return p, nil
	}
	return nil, errors.New("unauthorized")
}

func TestGetJobGraphTransportResponses(t *testing.T) {
	const rootID = "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	stub := &jobGraphStubService{
		result: controlsvc.JobGraph{
			RootJobID:       rootID,
			Direction:       controlsvc.JobGraphDirectionUpstream,
			MaxDepth:        2,
			MaxNodes:        10,
			IncludeTerminal: false,
			Nodes: []controlsvc.JobGraphNode{
				{ID: rootID, TenantID: "t1", Kind: domain.JobKindWorkload, State: domain.JobQueued, Depth: 0},
			},
			Edges:     []controlsvc.JobGraphEdge{},
			Truncated: false,
		},
	}

	transport := &Transport{JobBatchTransport: NewJobBatchTransport(stub)}
	core := NewStrictHTTPHandler(transport)
	scopes := authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:deploy"},
		WorkerLease: []string{"control:lease:worker"},
	}
	handler := auth.RequireAuthentication(staticTokenAuthenticator{
		principals: map[string]*auth.Principal{
			"read-tok":  {Subject: "reader", Scopes: []string{"control:read"}},
			"write-tok": {Subject: "writer", Scopes: []string{"control:write"}},
		},
	}, authz.RequireScopeAuthorization(scopes, core))

	t.Run("200 with query parameters", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/"+rootID+"/graph?direction=upstream&max_depth=2&max_nodes=10&include_terminal=false", http.NoBody)
		req.Header.Set("Authorization", "Bearer read-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if stub.lastID != rootID || stub.lastOpts.Direction != controlsvc.JobGraphDirectionUpstream || stub.lastOpts.MaxDepth != 2 || stub.lastOpts.MaxNodes != 10 || stub.lastOpts.IncludeTerminal == nil || *stub.lastOpts.IncludeTerminal {
			t.Fatalf("unexpected forwarded opts: id=%q opts=%+v", stub.lastID, stub.lastOpts)
		}
		var got JobGraph
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if got.RootJobId != rootID || len(got.Nodes) != 1 {
			t.Fatalf("unexpected response body: %+v", got)
		}
	})

	t.Run("400 on max_depth=0 or max_nodes=0", func(t *testing.T) {
		for _, q := range []string{"?max_depth=0", "?max_nodes=0"} {
			req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/"+rootID+"/graph"+q, http.NoBody)
			req.Header.Set("Authorization", "Bearer read-tok")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("query %s status = %d, want 400 (body=%s)", q, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("401 unauthorized without token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/"+rootID+"/graph", http.NoBody)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("403 forbidden without read scope", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/"+rootID+"/graph", http.NoBody)
		req.Header.Set("Authorization", "Bearer write-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})

	t.Run("404 not found from service", func(t *testing.T) {
		stub.err = &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeNotFound,
			StatusHint: http.StatusNotFound,
			Title:      "Not Found",
			Detail:     "job not found",
		}
		req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/"+rootID+"/graph", http.NoBody)
		req.Header.Set("Authorization", "Bearer read-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404 (body=%s)", rec.Code, rec.Body.String())
		}
	})
}
