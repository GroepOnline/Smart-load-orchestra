package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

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
	opts := conditionalMutationOptions(context.Background(), `"rev-7"`, "idem-1", &dry)
	if opts.Precondition.IfMatch == nil || *opts.Precondition.IfMatch != `"rev-7"` {
		t.Fatalf("if-match=%v", opts.Precondition.IfMatch)
	}
	if opts.DryRun {
		t.Fatalf("false dry_run became true")
	}
	if empty := conditionalMutationOptions(context.Background(), "", "", nil); empty.Precondition.IfMatch != nil {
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
