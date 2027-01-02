package storage

import (
	"testing"
)

func FuzzAppendEscapedS3URI(f *testing.F) {
	seeds := []string{
		"",
		"trusted/tenant-a/logs/build.tar.gz",
		"special/a b+c%20d~e_f-g.h/café&x=1?y#z",
		"///",
		"\x00\x1f\x7f\x80\xff",
	}
	for _, s := range seeds {
		f.Add(s, false)
		f.Add(s, true)
	}
	f.Fuzz(func(t *testing.T, s string, escapeSlash bool) {
		got := string(appendEscapedS3URI(nil, s, escapeSlash))
		want := refEscapeS3URI(s, escapeSlash)
		if got != want {
			t.Fatalf("appendEscapedS3URI(%q, %v) = %q, want %q", s, escapeSlash, got, want)
		}
	})
}

func FuzzValidateObjectPath(f *testing.F) {
	seeds := []string{
		"",
		"a",
		"a/b/c",
		".",
		"..",
		"a/../b",
		"a/./b",
		"a//b",
		"/leading",
		"trailing/",
		"a\x00b",
		"../a\x00b",
		"a\tb\x00c",
		"a\nb",
		"a\x7fb",
		"café/obj-ü",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, path string) {
		got := ValidateObjectPath(path)
		if path == "" || len(path) > MaxObjectKeyBytes {
			if got == nil {
				t.Fatalf("ValidateObjectPath(%q) returned nil for empty/oversized path", path)
			}
			return
		}
		want := validateObjectPathError(path)
		if (got == nil) != (want == nil) {
			t.Fatalf("ValidateObjectPath(%q) err=%v, ref err=%v", path, got, want)
		}
		if got != nil && got.Error() != want.Error() {
			t.Fatalf("ValidateObjectPath(%q) err=%q, ref err=%q", path, got.Error(), want.Error())
		}
	})
}

func FuzzGuardResolveAuthorize(f *testing.F) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "cache/trusted", Untrusted: "cache/untrusted"})
	if err != nil {
		f.Fatal(err)
	}
	f.Add("tnt_01", "dir/file.bin")
	f.Add("t1", "../escape")
	f.Add("..", "file.bin")
	f.Add("a/b", "file.bin")
	f.Add("t1", "a//b")
	f.Fuzz(func(t *testing.T, tenant, key string) {
		resolved, err := guard.Resolve(ScopeTrusted, tenant, key)
		if err != nil {
			return
		}
		if err := guard.Authorize(ScopeTrusted, tenant, resolved); err != nil {
			t.Fatalf("Authorize rejected own resolved key %q: %v", resolved, err)
		}
		if err := guard.Authorize(ScopeUntrusted, tenant, resolved); err == nil {
			t.Fatalf("cross-scope Authorize accepted trusted key %q", resolved)
		}
		otherTenant := tenant + "x"
		if err := guard.Authorize(ScopeTrusted, otherTenant, resolved); err == nil {
			t.Fatalf("cross-tenant Authorize accepted %q for tenant %q", resolved, otherTenant)
		}
	})
}

func FuzzHMACSHA256(f *testing.F) {
	f.Add([]byte("key"), []byte("data"))
	f.Add([]byte(""), []byte(""))
	f.Add(make([]byte, 80), make([]byte, 300))
	f.Fuzz(func(t *testing.T, key, data []byte) {
		want := refHMACSHA256(key, data)
		if got := hmacSHA256Bytes(key, data); got != want {
			t.Fatalf("hmacSHA256Bytes mismatch for len(key)=%d len(data)=%d", len(key), len(data))
		}
		if got := hmacSHA256String(key, string(data)); got != want {
			t.Fatalf("hmacSHA256String mismatch for len(key)=%d len(data)=%d", len(key), len(data))
		}
	})
}
