package storage

import (
	"strings"
	"testing"
)

func testGuard(t *testing.T) *Guard {
	t.Helper()
	guard, err := NewGuard(NamespacePolicy{
		Trusted:   "cache/trusted",
		Untrusted: "cache/untrusted/",
	})
	if err != nil {
		t.Fatal(err)
	}
	return guard
}

func TestNewGuard(t *testing.T) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "t", Untrusted: "u"})
	if err != nil {
		t.Fatal(err)
	}
	if guard.trusted != "t" || guard.untrusted != "u" {
		t.Fatalf("guard prefixes = %q, %q", guard.trusted, guard.untrusted)
	}
}

func TestNewGuardRejectsBadPolicies(t *testing.T) {
	for _, tt := range []struct {
		name    string
		policy  NamespacePolicy
		wantErr string
	}{
		{"empty trusted", NamespacePolicy{Trusted: "", Untrusted: "u"}, "trusted cache namespace prefix is empty"},
		{"empty untrusted", NamespacePolicy{Trusted: "t", Untrusted: "  "}, "untrusted cache namespace prefix is empty"},
		{"slashes only", NamespacePolicy{Trusted: "///", Untrusted: "u"}, "trusted cache namespace prefix is empty"},
		{"dotdot trusted", NamespacePolicy{Trusted: "a/../b", Untrusted: "u"}, "traversal segment"},
		{"dot segment", NamespacePolicy{Trusted: "a/./b", Untrusted: "u"}, "traversal segment"},
		{"double slash", NamespacePolicy{Trusted: "a//b", Untrusted: "u"}, "empty segment"},
		{"nul byte", NamespacePolicy{Trusted: "a\x00b", Untrusted: "u"}, "NUL byte"},
		{"control char", NamespacePolicy{Trusted: "a\tb", Untrusted: "u"}, "control character"},
		{"too long", NamespacePolicy{Trusted: strings.Repeat("a", MaxObjectKeyBytes+1), Untrusted: "u"}, "exceeds"},
		{"equal prefixes", NamespacePolicy{Trusted: "same", Untrusted: "same"}, "overlap"},
		{"prefix of other", NamespacePolicy{Trusted: "a", Untrusted: "a/b"}, "overlap"},
		{"other prefix of", NamespacePolicy{Trusted: "a/b/c", Untrusted: "a/b"}, "overlap"},
		{"trailing slash equal", NamespacePolicy{Trusted: "a/", Untrusted: "a"}, "overlap"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewGuard(tt.policy); err == nil {
				t.Fatal("expected error")
			} else if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewGuardAcceptsSiblingNamespaces(t *testing.T) {
	for _, policy := range []NamespacePolicy{
		{Trusted: "ab", Untrusted: "a/b"},
		{Trusted: "cache/trusted", Untrusted: "cache/untrusted"},
		{Trusted: "t-1", Untrusted: "t-2"},
	} {
		if _, err := NewGuard(policy); err != nil {
			t.Errorf("policy %+v rejected: %v", policy, err)
		}
	}
}

func TestGuardResolve(t *testing.T) {
	guard := testGuard(t)
	key, err := guard.Resolve(ScopeTrusted, "tnt_01J", "artifact/sha256.bin")
	if err != nil {
		t.Fatal(err)
	}
	if want := "cache/trusted/tnt_01J/artifact/sha256.bin"; key != want {
		t.Fatalf("Resolve = %q; want %q", key, want)
	}
	key, err = guard.Resolve(ScopeUntrusted, "tnt_02K", "pr-42/out.log")
	if err != nil {
		t.Fatal(err)
	}
	if want := "cache/untrusted/tnt_02K/pr-42/out.log"; key != want {
		t.Fatalf("Resolve = %q; want %q", key, want)
	}
}

func TestGuardResolveRejects(t *testing.T) {
	guard := testGuard(t)
	for _, tt := range []struct {
		name   string
		scope  Scope
		tenant string
		key    string
		want   string
	}{
		{"unknown scope", Scope("other"), "t1", "k", "unknown cache scope"},
		{"empty scope", Scope(""), "t1", "k", "unknown cache scope"},
		{"empty tenant", ScopeTrusted, "", "k", "cache tenant is empty"},
		{"dotdot tenant", ScopeTrusted, "..", "k", "traversal segment"},
		{"dot tenant", ScopeTrusted, ".", "k", "traversal segment"},
		{"slash tenant", ScopeTrusted, "a/b", "k", "invalid byte"},
		{"at tenant", ScopeTrusted, "a@b", "k", "invalid byte"},
		{"nul tenant", ScopeTrusted, "a\x00b", "k", "invalid byte"},
		{"empty key", ScopeTrusted, "t1", "", "object path is empty"},
		{"leading slash", ScopeTrusted, "t1", "/abs", "empty segment"},
		{"trailing slash", ScopeTrusted, "t1", "dir/", "empty segment"},
		{"double slash", ScopeTrusted, "t1", "a//b", "empty segment"},
		{"dotdot key", ScopeTrusted, "t1", "../secret", "traversal segment"},
		{"embedded dotdot", ScopeTrusted, "t1", "a/../b", "traversal segment"},
		{"dot segment", ScopeTrusted, "t1", "a/./b", "traversal segment"},
		{"nul key", ScopeTrusted, "t1", "a\x00b", "NUL byte"},
		{"control key", ScopeTrusted, "t1", "a\nb", "control character"},
		{"del key", ScopeTrusted, "t1", "a\x7fb", "control character"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := guard.Resolve(tt.scope, tt.tenant, tt.key); err == nil {
				t.Fatal("expected error")
			} else if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestGuardResolveLengthLimit(t *testing.T) {
	guard := testGuard(t)
	longKey := strings.Repeat("k", MaxObjectKeyBytes)
	if _, err := guard.Resolve(ScopeTrusted, "t1", longKey); err == nil {
		t.Fatal("expected resolved key length error")
	}
	maxTenant := strings.Repeat("n", MaxObjectKeyBytes)
	if _, err := guard.Resolve(ScopeTrusted, maxTenant, "k"); err == nil {
		t.Fatal("expected resolved key length error for long tenant")
	}
	// A key at exactly the protocol limit still resolves when the namespace fits.
	small, err := NewGuard(NamespacePolicy{Trusted: "t", Untrusted: "u"})
	if err != nil {
		t.Fatal(err)
	}
	fit := MaxObjectKeyBytes - len("t") - len("/") - len("t1") - len("/")
	if _, err := small.Resolve(ScopeTrusted, "t1", strings.Repeat("x", fit)); err != nil {
		t.Fatalf("boundary key rejected: %v", err)
	}
	if _, err := small.Resolve(ScopeTrusted, "t1", strings.Repeat("x", fit+1)); err == nil {
		t.Fatal("expected resolved key length error at boundary+1")
	}
}

func TestGuardAuthorize(t *testing.T) {
	guard := testGuard(t)
	objectKey, err := guard.Resolve(ScopeTrusted, "t1", "a/b/c")
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Authorize(ScopeTrusted, "t1", objectKey); err != nil {
		t.Fatalf("own key rejected: %v", err)
	}
	for _, tt := range []struct {
		name      string
		scope     Scope
		tenant    string
		objectKey string
		want      string
	}{
		{"untrusted scope", ScopeUntrusted, "t1", objectKey, "outside"},
		{"other tenant", ScopeTrusted, "t2", objectKey, "outside"},
		{"prefix only", ScopeTrusted, "t1", "cache/trusted/t1", "outside"},
		{"traversal suffix", ScopeTrusted, "t1", "cache/trusted/t1/../x", "traversal segment"},
		{"empty suffix", ScopeTrusted, "t1", "cache/trusted/t1/", "object path is empty"},
		{"double slash suffix", ScopeTrusted, "t1", "cache/trusted/t1//k", "empty segment"},
		{"nul suffix", ScopeTrusted, "t1", "cache/trusted/t1/k\x00", "NUL byte"},
		{"unknown scope", Scope("x"), "t1", objectKey, "unknown cache scope"},
		{"bad tenant", ScopeTrusted, "a/b", objectKey, "invalid byte"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := guard.Authorize(tt.scope, tt.tenant, tt.objectKey); err == nil {
				t.Fatal("expected error")
			} else if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestGuardCrossTrustIsolation(t *testing.T) {
	guard := testGuard(t)
	untrustedKey, err := guard.Resolve(ScopeUntrusted, "t1", "shared/name")
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Authorize(ScopeTrusted, "t1", untrustedKey); err == nil {
		t.Fatal("trusted scope authorized an untrusted key")
	}
	trustedKey, err := guard.Resolve(ScopeTrusted, "t1", "shared/name")
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Authorize(ScopeUntrusted, "t1", trustedKey); err == nil {
		t.Fatal("untrusted scope authorized a trusted key")
	}
	if trustedKey == untrustedKey {
		t.Fatal("trusted and untrusted keys collide")
	}
}

func TestGuardPrefix(t *testing.T) {
	guard := testGuard(t)
	prefix, err := guard.Prefix(ScopeUntrusted, "tnt_09Z")
	if err != nil {
		t.Fatal(err)
	}
	if want := "cache/untrusted/tnt_09Z/"; prefix != want {
		t.Fatalf("Prefix = %q; want %q", prefix, want)
	}
	if _, err := guard.Prefix(Scope("bad"), "t1"); err == nil {
		t.Fatal("expected error for unknown scope")
	}
	if _, err := guard.Prefix(ScopeTrusted, ""); err == nil {
		t.Fatal("expected error for empty tenant")
	}
}

func TestValidateObjectPathUnicode(t *testing.T) {
	guard := testGuard(t)
	key, err := guard.Resolve(ScopeTrusted, "t1", "café/obj-ü")
	if err != nil {
		t.Fatalf("unicode key rejected: %v", err)
	}
	if !strings.Contains(key, "café/obj-ü") {
		t.Fatalf("unicode key mangled: %q", key)
	}
}

func TestGuardAttemptScoping(t *testing.T) {
	guard := testGuard(t)

	prefix, err := guard.AttemptPrefix(ScopeUntrusted, "tnt_01", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatalf("AttemptPrefix: %v", err)
	}
	if want := "cache/untrusted/tnt_01/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV/"; prefix != want {
		t.Fatalf("AttemptPrefix = %q; want %q", prefix, want)
	}

	key, err := guard.ResolveAttempt(ScopeTrusted, "tnt_01", "att_02", "dist/app.tar.gz")
	if err != nil {
		t.Fatalf("ResolveAttempt: %v", err)
	}
	if want := "cache/trusted/tnt_01/attempts/att_02/dist/app.tar.gz"; key != want {
		t.Fatalf("ResolveAttempt = %q; want %q", key, want)
	}

	if err := guard.AuthorizeAttempt(ScopeTrusted, "tnt_01", "att_02", key); err != nil {
		t.Fatalf("AuthorizeAttempt own key rejected: %v", err)
	}
	if err := guard.AuthorizeAttempt(ScopeTrusted, "tnt_01", "att_03", key); err == nil {
		t.Fatal("AuthorizeAttempt allowed cross-attempt key")
	}
	if err := guard.AuthorizeAttempt(ScopeUntrusted, "tnt_01", "att_02", key); err == nil {
		t.Fatal("AuthorizeAttempt allowed cross-scope key")
	}

	for _, bad := range []struct {
		name      string
		attemptID string
		want      string
	}{
		{"empty", "", "attempt id is empty"},
		{"dot", ".", "traversal segment"},
		{"dotdot", "..", "traversal segment"},
		{"slash", "att_1/other", "invalid byte"},
		{"wildcard", "att_*", "invalid byte"},
		{"nul", "att_\x001", "invalid byte"},
	} {
		t.Run(bad.name, func(t *testing.T) {
			if _, err := guard.AttemptPrefix(ScopeUntrusted, "t1", bad.attemptID); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("AttemptPrefix(%q) err=%v, want %q", bad.attemptID, err, bad.want)
			}
			if _, err := guard.ResolveAttempt(ScopeUntrusted, "t1", bad.attemptID, "a.bin"); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("ResolveAttempt(%q) err=%v, want %q", bad.attemptID, err, bad.want)
			}
		})
	}
}
