package domain

import (
	"errors"
	"testing"
	"time"
)

func TestParseCronValidAndInvalid(t *testing.T) {
	valid := []string{
		"* * * * *",
		"0 2 * * *",
		"*/15 0-23/2 1,15 1-6 1-5",
		"5 4 * * 7",
		"30 18 29 2 *",
		"0 0 1,15 * 0,7",
	}
	for _, expr := range valid {
		if _, err := ParseCron(expr); err != nil {
			t.Errorf("ParseCron(%q) unexpected error: %v", expr, err)
		}
	}

	invalid := []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 0 *",
		"* * * 13 *",
		"* * * * 8",
		"*/0 * * * *",
		"5-2 * * * *",
		"1,,2 * * * *",
		"abc * * * *",
		"1/ * * * *",
	}
	for _, expr := range invalid {
		if _, err := ParseCron(expr); !errors.Is(err, ErrValidation) {
			t.Errorf("ParseCron(%q) = %v, want ErrValidation", expr, err)
		}
	}
}

func TestCronNextBasicAndDOMDOWSemantics(t *testing.T) {
	spec, err := ParseCron("0 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 5, 10, 1, 30, 0, 0, time.UTC)
	got, err := spec.Next(base, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 5, 10, 2, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
	// Exact match must advance strictly after.
	got2, err := spec.Next(want, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	want2 := time.Date(2026, 5, 11, 2, 0, 0, 0, time.UTC)
	if !got2.Equal(want2) {
		t.Fatalf("Next(exact) = %v, want %v", got2, want2)
	}

	// Both DOM and DOW restricted -> OR semantics (15th OR Monday).
	orSpec, err := ParseCron("0 9 15 * 1")
	if err != nil {
		t.Fatal(err)
	}
	// 2026-06-14 is Sunday; 2026-06-15 is Monday (matches both), 2026-06-22 is Monday (matches DOW).
	next1, err := orSpec.Next(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC), time.UTC)
	if err != nil || !next1.Equal(time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC)) {
		t.Fatalf("DOM|DOW next1 = %v, %v", next1, err)
	}
	next2, err := orSpec.Next(next1, time.UTC)
	if err != nil || !next2.Equal(time.Date(2026, 6, 22, 9, 0, 0, 0, time.UTC)) {
		t.Fatalf("DOM|DOW next2 = %v, %v", next2, err)
	}
}

func TestCronNextIANADSTTransitions(t *testing.T) {
	loc, err := time.LoadLocation("Europe/Amsterdam")
	if err != nil {
		t.Skipf("tzdata unavailable for Europe/Amsterdam: %v", err)
	}

	// Spring forward: 2026-03-29 02:00 CET -> 03:00 CEST (02:30 does not exist).
	springSpec, err := ParseCron("30 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	beforeSpring := time.Date(2026, 3, 29, 0, 0, 0, 0, time.UTC) // 01:00 CET
	gotSpring, err := springSpec.Next(beforeSpring, loc)
	if err != nil {
		t.Fatal(err)
	}
	// Must skip non-existent 2026-03-29 02:30 and land on 2026-03-30 02:30 CEST (00:30 UTC).
	wantSpring := time.Date(2026, 3, 30, 0, 30, 0, 0, time.UTC)
	if !gotSpring.Equal(wantSpring) {
		t.Fatalf("spring-forward Next = %v (%v local), want %v", gotSpring, gotSpring.In(loc), wantSpring)
	}

	// Fall back: 2026-10-25 03:00 CEST -> 02:00 CET.
	// Stepping in UTC visits 02:30 CEST (00:30 UTC) and 02:30 CET (01:30 UTC) monotonically without looping.
	fallSpec, err := ParseCron("30 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	beforeFall := time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC) // 02:00 CEST
	firstFall, err := fallSpec.Next(beforeFall, loc)
	if err != nil {
		t.Fatal(err)
	}
	wantFirst := time.Date(2026, 10, 25, 0, 30, 0, 0, time.UTC)
	if !firstFall.Equal(wantFirst) {
		t.Fatalf("fall-back first = %v, want %v", firstFall, wantFirst)
	}
	secondFall, err := fallSpec.Next(firstFall, loc)
	if err != nil {
		t.Fatal(err)
	}
	if !secondFall.After(firstFall) {
		t.Fatalf("fall-back second %v not after first %v", secondFall, firstFall)
	}
}

func TestCronBetweenBounded(t *testing.T) {
	spec, err := ParseCron("0 * * * *")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 5, 10, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 5, 10, 3, 0, 0, 0, time.UTC)

	ticks, err := spec.Between(start, end, time.UTC, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ticks) != 4 {
		t.Fatalf("want 4 hourly ticks [00,01,02,03], got %d: %v", len(ticks), ticks)
	}
	if _, err := spec.Between(start, end, time.UTC, 3); !errors.Is(err, ErrValidation) {
		t.Fatalf("exceeding maxFires: got %v, want ErrValidation", err)
	}
	if _, err := spec.Between(end, start, time.UTC, 10); !errors.Is(err, ErrValidation) {
		t.Fatalf("inverted range: got %v, want ErrValidation", err)
	}
	if _, err := spec.Between(start, end, time.UTC, 0); !errors.Is(err, ErrValidation) {
		t.Fatalf("non-positive maxFires: got %v, want ErrValidation", err)
	}
}

func TestCronStepDayWildcardIntersection(t *testing.T) {
	// Vixie cron: "*/2" in DOM starts with "*" so it is treated as a wildcard and
	// intersects with DOW=1 (odd-numbered Mondays only, not odd days OR Mondays).
	spec, err := ParseCron("0 0 */2 * 1")
	if err != nil {
		t.Fatal(err)
	}
	// 2026-06-01 is Monday (odd). Next odd-numbered Monday is 2026-06-15
	// (skipping Wed June 3 which is odd, and Mon June 8 which is even).
	got, err := spec.Next(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next(0 0 */2 * 1) = %v, want %v", got, want)
	}

	// Symmetric check: DOM=15 with DOW="*/2" (Sun/Tue/Thu/Sat) must only fire on
	// the 15th when the 15th falls on an even weekday (2026-08-15 is Saturday;
	// 2026-06-15 is Monday and 2026-07-15 is Wednesday, both skipped).
	spec2, err := ParseCron("0 0 15 * */2")
	if err != nil {
		t.Fatal(err)
	}
	got2, err := spec2.Next(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	want2 := time.Date(2026, 8, 15, 0, 0, 0, 0, time.UTC)
	if !got2.Equal(want2) {
		t.Fatalf("Next(0 0 15 * */2) = %v, want %v", got2, want2)
	}
}
