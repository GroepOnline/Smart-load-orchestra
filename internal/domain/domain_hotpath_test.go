package domain

import (
	"cmp"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func refULIDString(u ULID) string {
	var out [ulidTextLen]byte
	for i := range ulidTextLen {
		shift := 125 - 5*i
		var v byte
		for j := range 5 {
			p := shift + j
			if p > 127 {
				continue
			}
			if u[15-p/8]&(1<<uint(p%8)) != 0 {
				v |= 1 << uint(j)
			}
		}
		out[i] = ulidAlphabet[v]
	}
	return string(out[:])
}

func refCronNext(c CronSpec, after time.Time, loc *time.Location) (time.Time, error) {
	if loc == nil {
		loc = time.UTC
	}
	curUTC := after.UTC().Truncate(time.Minute).Add(time.Minute)
	limitUTC := curUTC.AddDate(5, 0, 0)
	for curUTC.Before(limitUTC) {
		local := curUTC.In(loc)
		if !c.matchesMonth(local.Month()) {
			nextMonth := time.Date(local.Year(), local.Month()+1, 1, 0, 0, 0, 0, loc)
			curUTC = advancePast(curUTC, nextMonth.UTC())
			continue
		}
		if !c.matchesDay(local.Day(), local.Weekday()) {
			nextDay := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc)
			curUTC = advancePast(curUTC, nextDay.UTC())
			continue
		}
		if !c.matchesHour(local.Hour()) {
			rem := max(60-local.Minute(), 1)
			curUTC = curUTC.Add(time.Duration(rem) * time.Minute)
			continue
		}
		if !c.matchesMinute(local.Minute()) {
			curUTC = curUTC.Add(time.Minute)
			continue
		}
		return curUTC, nil
	}
	return time.Time{}, ErrValidation
}

func TestHotPathULIDEncodeDecodeParity(t *testing.T) {
	vectors := make([]ULID, 0, 130+256)
	vectors = append(vectors, ULID{}, ULID{
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
	})
	for bit := range 128 {
		var u ULID
		u[bit/8] = 1 << uint(bit%8)
		vectors = append(vectors, u)
	}
	for i := range 256 {
		var u ULID
		for b := range 16 {
			u[b] = byte((i*31 + b*17) & 0xFF)
		}
		vectors = append(vectors, u)
	}

	for _, u := range vectors {
		want := refULIDString(u)
		got := u.String()
		if got != want {
			t.Fatalf("ULID.String() = %q, want %q for %x", got, want, u)
		}
		mt, err := u.MarshalText()
		if err != nil || string(mt) != want {
			t.Fatalf("MarshalText() = %q, %v; want %q", string(mt), err, want)
		}
		parsed, err := ParseULID(got)
		if err != nil || parsed != u {
			t.Fatalf("ParseULID(%q) = %x, %v; want %x", got, parsed, err, u)
		}
		var unm ULID
		if err := unm.UnmarshalText(mt); err != nil || unm != u {
			t.Fatalf("UnmarshalText(%q) = %x, %v; want %x", string(mt), unm, err, u)
		}
	}

	// Crockford look-alike decoding in ParseULID vs strict uppercase rejection in ValidateEntityID.
	if _, err := ParseULID("01ARZ3NDEKTSV4RRFFQ69G5Fio"); err != nil {
		t.Fatalf("ParseULID look-alike failed: %v", err)
	}
	if err := ValidateEntityID(KindJob, "job_01ARZ3NDEKTSV4RRFFQ69G5Fio"); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("ValidateEntityID accepted non-canonical look-alike: %v", err)
	}
	if _, err := ParseULID("01ARZ3NDEKTSV4RRFFQ69G5F!V"); !errors.Is(err, ErrInvalidULID) || !strings.Contains(err.Error(), `"!"`) {
		t.Fatalf("ParseULID bad char error = %v", err)
	}
}

func TestHotPathCronNextParityAcrossTimezones(t *testing.T) {
	zones := []string{"UTC", "Europe/Amsterdam", "America/New_York", "Australia/Lord_Howe"}
	exprs := []string{
		"* * * * *",
		"59 23 * * *",
		"30 2 * * *",
		"15 2 * * *",
		"0 0 29 2 *",
		"*/15 0-23/2 1,15 1-6 1-5",
		"0 9 15 * 1",
		"0 0 */2 * 1",
		"45 1,2,3 * 3,10 *",
	}
	starts := []time.Time{
		time.Date(2026, 3, 28, 23, 55, 0, 0, time.UTC),  // EU spring forward
		time.Date(2026, 10, 24, 23, 55, 0, 0, time.UTC), // EU fall back
		time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC),    // US spring forward
		time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC),   // US fall back
		time.Date(2026, 4, 4, 15, 0, 0, 0, time.UTC),    // Lord Howe -30m fall back
		time.Date(2026, 10, 3, 15, 0, 0, 0, time.UTC),   // Lord Howe +30m spring forward
		time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC), // Year rollover
	}

	for _, zone := range zones {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Skipf("tzdata unavailable for %s: %v", zone, err)
		}
		for _, expr := range exprs {
			spec, err := ParseCron(expr)
			if err != nil {
				t.Fatalf("ParseCron(%q): %v", expr, err)
			}
			for _, start := range starts {
				cur := start
				for step := range 4 {
					got, err := spec.Next(cur, loc)
					want, wantErr := refCronNext(spec, cur, loc)
					if (err != nil) != (wantErr != nil) {
						t.Fatalf("zone=%s expr=%q start=%v step=%d err=%v wantErr=%v", zone, expr, cur, step, err, wantErr)
					}
					if err == nil && !got.Equal(want) {
						t.Fatalf("zone=%s expr=%q start=%v step=%d got=%v want=%v", zone, expr, cur, step, got, want)
					}
					cur = got
				}
			}
		}
	}
}

func TestHotPathParseCronUnicodeWhitespace(t *testing.T) {
	spec, err := ParseCron("0\u00a02\u00a0*\u00a0*\u00a0*")
	if err != nil {
		t.Fatalf("ParseCron unicode whitespace: %v", err)
	}
	got, err := spec.Next(time.Date(2026, 5, 10, 1, 0, 0, 0, time.UTC), nil)
	if err != nil {
		t.Fatalf("Next(nil loc): %v", err)
	}
	want := time.Date(2026, 5, 10, 2, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestHotPathImpactHelpersParity(t *testing.T) {
	cases := [][]string{
		nil,
		{},
		{""},
		{"", ""},
		{"a"},
		{"a", "b"},
		{"ab"},
		{"a\x00", "b"},
		{"a", "\x00b"},
		{"self-hosted", "linux", "amd64"},
		{"self-hosted", "linux", "arm64"},
	}
	for _, a := range cases {
		for _, b := range cases {
			got := compareJoinedNull(a, b)
			want := cmp.Compare(strings.Join(a, "\x00"), strings.Join(b, "\x00"))
			if got != want {
				t.Fatalf("compareJoinedNull(%q, %q) = %d, want %d", a, b, got, want)
			}
		}
	}

	for _, s := range []string{"", "lock", ".lock", ".LOCK", ".LoCk", "refs/heads/a.Lock", "refs/heads/a.loc"} {
		if got, want := hasLockSuffix(s), strings.HasSuffix(strings.ToLower(s), ".lock"); got != want {
			t.Fatalf("hasLockSuffix(%q) = %v, want %v", s, got, want)
		}
	}

	if ValidSHA256Digest("sha256:0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef") {
		t.Fatal("uppercase sha256 digest accepted")
	}
	if validGitSHA("0123456789ABCDEF0123456789abcdef01234567") {
		t.Fatal("uppercase git sha accepted")
	}
	if ValidPullMergeRef("refs/pull/01/merge") || ValidPullMergeRef("refs/pull/1/2/merge") {
		t.Fatal("invalid pull merge ref accepted")
	}
	if ValidMergeGroupRef("refs/heads/gh-readonly-queue/main/pr-1-extra-0123456789abcdef0123456789abcdef01234567") {
		t.Fatal("merge group ref with extra dash accepted")
	}
}

func TestHotPathKindsAndETagParity(t *testing.T) {
	for _, kind := range EntityKinds() {
		if !kind.Valid() {
			t.Fatalf("kind %q reported invalid", kind)
		}
		if got, want := kind.Prefix(), kindPrefix[kind]; got != want {
			t.Fatalf("kind %q Prefix() = %q, want %q", kind, got, want)
		}
	}
	if EntityKind("").Valid() || EntityKind("unknown-kind").Valid() {
		t.Fatal("invalid EntityKind reported valid")
	}
	for _, rev := range []int64{1, 42, 42195, math.MaxInt64} {
		tag := ETag(rev)
		parsed, err := ParseETag(tag)
		if err != nil || parsed != rev {
			t.Fatalf("ETag(%d) = %q -> ParseETag = %d, %v", rev, tag, parsed, err)
		}
	}
	if _, err := parseVersion("1.2.3"); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("parseVersion(1.2.3) = %v, want ErrSchemaVersion", err)
	}
}

func TestHotPathZeroAllocInvariants(t *testing.T) {
	raw := []byte("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	var u ULID
	spec, err := ParseCron("59 23 * * *")
	if err != nil {
		t.Fatal(err)
	}
	after := time.Date(2026, 5, 10, 0, 1, 0, 0, time.UTC)

	checks := []struct {
		name string
		fn   func()
	}{
		{"ParseULID", func() { _, _ = ParseULID("01ARZ3NDEKTSV4RRFFQ69G5FAV") }},
		{"ULID.UnmarshalText", func() { _ = u.UnmarshalText(raw) }},
		{"ValidateEntityID", func() { _ = ValidateEntityID(KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV") }},
		{"ParseCron", func() { _, _ = ParseCron("*/15 0-23/2 1,15 1-6 1-5") }},
		{"CronSpec.Next(UTC)", func() { _, _ = spec.Next(after, time.UTC) }},
		{"ValidSHA256Digest", func() {
			_ = ValidSHA256Digest("sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		}},
		{"validGitSHA", func() { _ = validGitSHA("0123456789abcdef0123456789abcdef01234567") }},
		{"ValidExecutionFreshnessRef(pull)", func() { _ = ValidExecutionFreshnessRef("refs/pull/4281/merge") }},
		{"ValidExecutionFreshnessRef(mq)", func() {
			_ = ValidExecutionFreshnessRef("refs/heads/gh-readonly-queue/main/pr-588-0123456789abcdef0123456789abcdef01234567")
		}},
		{"EntityKind.Prefix", func() { _ = KindPool.Prefix() }},
	}

	for _, tc := range checks {
		allocs := testing.AllocsPerRun(50, tc.fn)
		if allocs != 0 {
			t.Errorf("%s allocated %.1f allocs/run, want 0", tc.name, allocs)
		}
	}
}
