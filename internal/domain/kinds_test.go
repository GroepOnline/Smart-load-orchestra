package domain

import (
	"errors"
	"testing"
)

func TestEntityKinds(t *testing.T) {
	kinds := EntityKinds()
	if len(kinds) != 20 {
		t.Fatalf("want 20 kinds, got %d", len(kinds))
	}
	seen := map[string]bool{}
	for _, k := range kinds {
		if !k.Valid() {
			t.Errorf("%s not registered", k)
		}
		if k.Prefix() == "" || k.SchemaName() != string(k) {
			t.Errorf("%s: bad prefix/schema", k)
		}
		if seen[k.Prefix()] {
			t.Errorf("duplicate prefix %s", k.Prefix())
		}
		seen[k.Prefix()] = true
		if got, err := KindForPrefix(k.Prefix()); err != nil || got != k {
			t.Errorf("KindForPrefix(%q) = %s, %v", k.Prefix(), got, err)
		}
	}
	if _, err := KindForPrefix("nope"); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("bogus prefix: %v", err)
	}
}

func TestKindForID(t *testing.T) {
	if got, err := KindForID("polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"); err != nil || got != KindPool {
		t.Fatalf("pool: %s %v", got, err)
	}
	if got, err := KindForID("pol_01ARZ3NDEKTSV4RRFFQ69G5FAV"); err != nil || got != KindPlatformPolicy {
		t.Fatalf("policy: %s %v", got, err)
	}
	if _, err := KindForID("no-separator"); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("no separator: %v", err)
	}
	if _, err := KindForID("zzz_01ARZ3NDEKTSV4RRFFQ69G5FAV"); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("unknown prefix: %v", err)
	}
}

func TestETag(t *testing.T) {
	if got := ETag(42); got != `"rev-42"` {
		t.Fatalf("ETag = %s", got)
	}
	for _, in := range []string{`"rev-42"`, `"rev-042"`} {
		if n, err := ParseETag(in); err != nil || n != 42 {
			t.Fatalf("ParseETag(%q) = %d, %v", in, n, err)
		}
	}
	for _, in := range []string{"", "rev-42", `"rev-1`, `rev-1"`, `"""rev-1"""`, `"rev-+1"`, "x-42", "rev-", "rev-0", "rev-abc", `"rev-"`} {
		if _, err := ParseETag(in); err == nil {
			t.Errorf("ParseETag(%q) accepted", in)
		}
	}
}

func TestCompareVersions(t *testing.T) {
	for _, tc := range []struct {
		a, b SchemaVersion
		want int
	}{
		{"1.0", "1.0", 0}, {"1.0", "2.0", -1}, {"2.0", "1.0", 1},
		{"1.1", "1.0", 1}, {"1", "1.0", 0}, {"0.9", "1.0", -1},
	} {
		if got, err := compareVersions(tc.a, tc.b); err != nil || got != tc.want {
			t.Errorf("compareVersions(%s, %s) = %d, %v", tc.a, tc.b, got, err)
		}
	}
	for _, bad := range []SchemaVersion{"", "x.y", "1.x", "-1.0", "1.2.3", ".", "1.-2"} {
		if _, err := compareVersions(bad, "1.0"); !errors.Is(err, ErrSchemaVersion) {
			t.Errorf("compareVersions(%q) = %v", bad, err)
		}
	}
}
