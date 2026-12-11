package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestCreateJobRejectsTrailingJSONBeforeAdmission(t *testing.T) {
	handler := NewStrictHTTPHandler(strictFixture{err: errors.New("admission reached")})
	server := httptest.NewServer(handler)
	defer server.Close()
	valid := `{"tenant_id":"tenant","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","priority":10,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"logical"}`
	for _, tt := range []struct {
		name string
		body string
		want int
	}{
		{"single JSON value", valid, 500},
		{"trailing JSON value", valid + " {}", 400},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/control/jobs", strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "http-admission")
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Fatalf("status=%d want %d", resp.StatusCode, tt.want)
			}
		})
	}
}

func TestMutationOptions(t *testing.T) {
	dry := true
	opts := mutationOptions(context.Background(), "idem-1", &dry)
	if opts.IdempotencyKey != "idem-1" || !opts.DryRun {
		t.Fatalf("mutation options=%+v", opts)
	}
	if got := mutationOptions(context.Background(), "idem-1", nil); got.DryRun {
		t.Fatalf("nil dry_run became true: %+v", got)
	}
}

func TestConditionalMutationOptions(t *testing.T) {
	dry := false
	opts := conditionalMutationOptions(context.Background(), `"rev-7"`, &dry)
	if opts.Precondition.IfMatch == nil || *opts.Precondition.IfMatch != `"rev-7"` {
		t.Fatalf("if-match=%v", opts.Precondition.IfMatch)
	}
	if opts.DryRun {
		t.Fatalf("false dry_run became true")
	}
	if empty := conditionalMutationOptions(context.Background(), "", nil); empty.Precondition.IfMatch != nil {
		t.Fatalf("empty if-match was smuggled into precondition: %v", empty.Precondition.IfMatch)
	}
}

func TestListCursor(t *testing.T) {
	if got := listCursor(nil); got != "" {
		t.Fatalf("nil cursor=%q", got)
	}
	cursor := "abc"
	if got := listCursor(&cursor); got != "abc" {
		t.Fatalf("cursor=%q", got)
	}
}

func TestMutationOptionsPropagateVerifiedPrincipal(t *testing.T) {
	ctx := auth.WithPrincipal(context.Background(), &auth.Principal{Subject: "subject-1", Scopes: []string{"control", "control:approve"}})
	opts := mutationOptions(ctx, "idem-1", nil)
	if opts.Reviewer != "subject-1" || len(opts.Scopes) != 2 || opts.Scopes[1] != "control:approve" {
		t.Fatalf("principal not propagated: %+v", opts)
	}
}
