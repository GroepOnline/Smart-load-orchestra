package control

import "testing"

func TestMutationOptions(t *testing.T) {
	dry := true
	opts := mutationOptions("idem-1", &dry)
	if opts.IdempotencyKey != "idem-1" || !opts.DryRun {
		t.Fatalf("mutation options=%+v", opts)
	}
	if got := mutationOptions("idem-1", nil); got.DryRun {
		t.Fatalf("nil dry_run became true: %+v", got)
	}
}

func TestConditionalMutationOptions(t *testing.T) {
	dry := false
	opts := conditionalMutationOptions(`"rev-7"`, &dry)
	if opts.Precondition.IfMatch == nil || *opts.Precondition.IfMatch != `"rev-7"` {
		t.Fatalf("if-match=%v", opts.Precondition.IfMatch)
	}
	if opts.DryRun {
		t.Fatalf("false dry_run became true")
	}
	if empty := conditionalMutationOptions("", nil); empty.Precondition.IfMatch != nil {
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
