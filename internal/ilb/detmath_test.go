package ilb

import (
	"math"
	"math/bits"
	"math/rand/v2"
	"testing"
)

func TestQuantizeDequantizeRoundTrip(t *testing.T) {
	for _, x := range []float64{0, 0.5, 0.9, 1, 2.5, 0.123456, 63.75} {
		if got := Dequantize(Quantize(x)); math.Abs(got-x) > 1e-6 {
			t.Errorf("roundtrip(%v) = %v", x, got)
		}
	}
	if Quantize(0.5) != 500000 {
		t.Fatal("quantize(0.5) != 500000")
	}
	if Quantize(-0.4) != -400000 {
		t.Fatal("quantize(-0.4) != -400000")
	}
}

func TestScoreMicro(t *testing.T) {
	if got := ScoreMicro(1.25); got != 1_250_000 {
		t.Fatalf("ScoreMicro(1.25) = %d", got)
	}
	if got := ScoreMicro(-0.25); got != -250_000 {
		t.Fatalf("ScoreMicro(-0.25) = %d", got)
	}
}

func TestUpdateEWMA(t *testing.T) {
	if got := UpdateEWMA(1_000_000, 0, 500_000); got != 500_000 {
		t.Fatalf("ewma(1.0 -> 0, g=0.5) = %d, want 500000", got)
	}
	if got := UpdateEWMA(1_000_000, 2_000_000, 900_000); got != 1_100_000 {
		t.Fatalf("ewma(1.0 -> 2.0, g=0.9) = %d, want 1100000", got)
	}
	if got := UpdateEWMA(777_000, 777_000, 850_000); got != 777_000 {
		t.Fatalf("ewma fixed point = %d, want 777000", got)
	}
	// Monotonic toward the sample.
	prev := int64(0)
	for range 20 {
		prev = UpdateEWMA(prev, 1_000_000, 500_000)
	}
	if prev < 999_000 || prev > 1_000_000 {
		t.Fatalf("ewma did not converge to sample: %d", prev)
	}
}

func TestUpdatePeakEWMA(t *testing.T) {
	// Rising sample attacks immediately.
	if got := UpdatePeakEWMA(500_000, 2_000_000, 900_000); got != 2_000_000 {
		t.Fatalf("peak attack = %d, want 2000000", got)
	}
	// Falling sample decays at the EWMA rate, not instantly.
	got := UpdatePeakEWMA(2_000_000, 400_000, 500_000)
	if got <= 400_000 || got >= 2_000_000 {
		t.Fatalf("peak decay = %d, want strictly inside (400000, 2000000)", got)
	}
	if UpdatePeakEWMA(2_000_000, 400_000, 500_000) != 1_200_000 {
		t.Fatalf("peak decay exact = %d, want 1200000", got)
	}
}

func TestDecayCounts(t *testing.T) {
	if got := DecayCounts(1_000_000, 900_000); got != 900_000 {
		t.Fatalf("decay = %d, want 900000", got)
	}
	if got := DecayCounts(0, 900_000); got != 0 {
		t.Fatalf("decay of zero = %d", got)
	}
}

func TestLnMicro(t *testing.T) {
	for _, tt := range []struct {
		x    int64
		want int64
		tol  int64
	}{
		{1_000_000, 0, 0},
		{2_000_000, 693_147, 1},
		{4_000_000, 1_386_294, 1},
		{2_718_282, 1_000_000, 16},
		{10_000_000, 2_302_585, 16},
		{500_000, -693_147, 16},
		{250_000, -1_386_294, 16},
		{1, -13_815_511, 64},
		{0, 0, 0},
		{-5, 0, 0},
	} {
		if got := lnMicro(tt.x); got < tt.want-tt.tol || got > tt.want+tt.tol {
			t.Errorf("lnMicro(%d) = %d, want %d±%d", tt.x, got, tt.want, tt.tol)
		}
	}
	// ln(a*b) = ln(a)+ln(b) within fixed-point error.
	if diff := lnMicro(6_000_000) - lnMicro(3_000_000) - lnMicro(2_000_000); diff < -2 || diff > 2 {
		t.Fatalf("ln(6)-ln(3)-ln(2) = %d", diff)
	}
}

func TestSqrtMicro(t *testing.T) {
	for _, tt := range []struct {
		x, want int64
	}{
		{0, 0},
		{-3, 0},
		{1_000_000, 1_000_000},
		{4_000_000, 2_000_000},
		{250_000, 500_000},
	} {
		if got := sqrtMicro(tt.x); got != tt.want {
			t.Errorf("sqrtMicro(%d) = %d, want %d", tt.x, got, tt.want)
		}
	}
	// Floor semantics: sqrt(2) ≈ 1.414213.
	if got := sqrtMicro(2_000_000); got != 1_414_213 {
		t.Fatalf("sqrtMicro(2) = %d, want 1414213", got)
	}
	// Overflow clamp must not panic.
	if got := sqrtMicro(math.MaxInt64); got <= 0 {
		t.Fatalf("sqrtMicro(max) = %d", got)
	}
}

func TestISqrt(t *testing.T) {
	if isqrt(0) != 0 || isqrt(1) != 1 || isqrt(2) != 1 {
		t.Fatal("isqrt small values")
	}
	if isqrt(9) != 3 || isqrt(15) != 3 || isqrt(16) != 4 {
		t.Fatal("isqrt boundaries")
	}
	if isqrt(math.MaxInt64) != 3_037_000_499 {
		t.Fatalf("isqrt(maxInt64) = %d", isqrt(math.MaxInt64))
	}
}

func TestUCB1BonusMicro(t *testing.T) {
	// Disabled by mu or by a total at/below 1.
	if got := ucb1BonusMicroForLog(1_000_000, lnMicro(10_000_000), 0); got != 0 {
		t.Fatalf("bonus with mu=0 = %d", got)
	}
	if got := ucb1BonusMicroForLog(1_000_000, lnMicro(1_000_000), 2_000_000); got != 0 {
		t.Fatalf("bonus with total=1 = %d", got)
	}
	// Never-played arm dominates every played one.
	unplayed := ucb1BonusMicroForLog(0, lnMicro(10_000_000), 1_000_000)
	played := ucb1BonusMicroForLog(1_000_000, lnMicro(10_000_000), 1_000_000)
	if unplayed <= played {
		t.Fatalf("unplayed bonus %d <= played %d", unplayed, played)
	}
	// Bonus shrinks as the arm is played more.
	if ucb1BonusMicroForLog(2_000_000, lnMicro(10_000_000), 1_000_000) >= played {
		t.Fatal("bonus did not shrink with more plays")
	}
	// Bonus grows as the pool total grows.
	if ucb1BonusMicroForLog(1_000_000, lnMicro(100_000_000), 1_000_000) <= played {
		t.Fatal("bonus did not grow with larger total")
	}
}

func TestDeterministicRepeat(t *testing.T) {
	// The same inputs must reproduce the exact same bit pattern; this is the
	// property the cross-arch gate relies on.
	ewma := UpdateEWMA(1_234_567, 8_765_432, 777_777)
	ln := lnMicro(987_654_321)
	for range 3 {
		if got := UpdateEWMA(1_234_567, 8_765_432, 777_777); got != ewma {
			t.Fatalf("ewma not repeatable: %d != %d", got, ewma)
		}
		if got := lnMicro(987_654_321); got != ln {
			t.Fatalf("lnMicro not repeatable: %d != %d", got, ln)
		}
	}
}

func TestDeterministicNumericBoundaries(t *testing.T) {
	for _, tc := range []struct {
		value float64
		want  int64
	}{{math.NaN(), 0}, {math.Inf(1), math.MaxInt64}, {math.Inf(-1), math.MinInt64}} {
		if got := ScoreMicro(tc.value); got != tc.want {
			t.Errorf("ScoreMicro(%v) = %d, want %d", tc.value, got, tc.want)
		}
	}
	if got := DecayCounts(math.MaxInt64, 970_000); got != 8_946_670_875_749_132_532 {
		t.Errorf("large discounted count = %d", got)
	}
	if got := mulMicro(math.MinInt64, microScale); got != math.MinInt64 {
		t.Errorf("scaled minimum = %d", got)
	}
	if got := UpdateOnAssign(LearnState{AssignmentsMicro: math.MaxInt64}).AssignmentsMicro; got != math.MaxInt64 {
		t.Errorf("saturated assignment count = %d", got)
	}
	first := UpdateOnOutcome(LearnState{}, 10, 0, false, 500_000, 500_000, 0)
	second := UpdateOnOutcome(first, 20, 0, false, 500_000, 500_000, 1)
	if second.LatencyMicro != 15*microScale {
		t.Errorf("epoch outcome was discarded: EWMA = %d", second.LatencyMicro)
	}
}

func TestMulMicroFastAndOverflowPaths(t *testing.T) {
	cases := []struct {
		name string
		a, b int64
		want int64
	}{
		{"zero_left", 0, 1_234_567, 0},
		{"zero_right", 1_234_567, 0, 0},
		{"zero_neg", 0, -1_234_567, 0},
		{"fast_pos", 2_500_000, 4_000_000, 10_000_000},
		{"fast_neg_a", -2_500_000, 4_000_000, -10_000_000},
		{"fast_neg_b", 2_500_000, -4_000_000, -10_000_000},
		{"fast_both_neg", -2_500_000, -4_000_000, 10_000_000},
		{"fast_trunc_toward_zero", -500_000, 1, 0},
		{"fast_hi_zero_large", 4_000_000_000, 4_000_000_000, 16_000_000_000_000},
		{"div64_path_pos", math.MaxInt64, 500_000, math.MaxInt64 / 2},
		{"div64_path_neg", math.MinInt64, 500_000, math.MinInt64 / 2},
		{"div64_clamp_pos", math.MaxInt64, microScale + 1, math.MaxInt64},
		{"div64_clamp_neg", math.MinInt64, microScale + 1, math.MinInt64},
		{"sat_hi_ge_scale_pos", math.MaxInt64, math.MaxInt64, math.MaxInt64},
		{"sat_hi_ge_scale_neg", math.MaxInt64, -math.MaxInt64, math.MinInt64},
		{"sat_min_times_min", math.MinInt64, math.MinInt64, math.MaxInt64},
		{"sat_min_times_max", math.MinInt64, math.MaxInt64, math.MinInt64},
	}
	for _, tc := range cases {
		if got := mulMicro(tc.a, tc.b); got != tc.want {
			t.Errorf("%s: mulMicro(%d, %d) = %d, want %d", tc.name, tc.a, tc.b, got, tc.want)
		}
	}
}

func TestISqrtBoundaries(t *testing.T) {
	if isqrt(-1) != 0 || isqrt(math.MinInt64) != 0 {
		t.Fatal("negative isqrt must return 0")
	}
	roots := []uint64{0, 1, 2, 3, 4, 15, 16, 255, 256, 65_535, 65_536, 1_000_000, 1 << 30, 3_037_000_499}
	for _, r := range roots {
		sq := r * r
		if sq <= math.MaxInt64 {
			if got := isqrt(int64(sq)); uint64(got) != r {
				t.Errorf("isqrt(%d^2=%d) = %d, want %d", r, sq, got, r)
			}
			if sq > 0 {
				if got := isqrt(int64(sq - 1)); uint64(got) != r-1 {
					t.Errorf("isqrt(%d^2-1=%d) = %d, want %d", r, sq-1, got, r-1)
				}
			}
			if r > 0 && sq < math.MaxInt64 {
				if got := isqrt(int64(sq + 1)); uint64(got) != r {
					t.Errorf("isqrt(%d^2+1=%d) = %d, want %d", r, sq+1, got, r)
				}
			}
		}
	}
	if got := isqrt(math.MaxInt64); got != 3_037_000_499 {
		t.Fatalf("isqrt(MaxInt64) = %d, want 3037000499", got)
	}
}

func isqrtNewtonRef(n int64) int64 {
	if n < 2 {
		if n < 0 {
			return 0
		}
		return n
	}
	u := uint64(n)
	x := uint64(1) << ((bits.Len64(u) + 1) >> 1)
	for {
		y := (x + u/x) >> 1
		if y >= x {
			return int64(x)
		}
		x = y
	}
}

func assertISqrtExact(t *testing.T, n int64) {
	t.Helper()
	got := isqrt(n)
	want := isqrtNewtonRef(n)
	if got != want {
		t.Fatalf("isqrt(%d) = %d, Newton ref = %d", n, got, want)
	}
	if n < 0 {
		if got != 0 {
			t.Fatalf("isqrt(%d) = %d, want 0", n, got)
		}
		return
	}
	u := uint64(n)
	r := uint64(got)
	if r*r > u || (r+1)*(r+1) <= u {
		t.Fatalf("isqrt(%d) = %d violates r^2 <= n < (r+1)^2", n, got)
	}
}

func TestISqrtPrecisionAndNewtonEquivalence(t *testing.T) {
	// Explicit boundary cases including 0..4, 2^53 ± 1, (3037000499)^2 ± 1,
	// MaxInt64, and squares above 2^53 that force both float64 overshoot (r--)
	// and float64 undershoot (r++) correction loops.
	const maxRoot uint64 = 3_037_000_499
	const two53 int64 = 1 << 53
	boundaries := []int64{
		math.MinInt64, -1, 0, 1, 2, 3, 4, 5, 8, 9, 10,
		two53 - 1, two53, two53 + 1,
		int64(maxRoot*maxRoot - 1),
		int64(maxRoot * maxRoot),
		int64(maxRoot*maxRoot + 1),
		math.MaxInt64 - 1,
		math.MaxInt64,
	}
	for _, n := range boundaries {
		assertISqrtExact(t, n)
	}

	// Squares above 2^53 where float64(r^2 ± 1) rounds both up and down.
	for _, r := range []uint64{(1 << 27) + 1, (1 << 27) + 3, (1 << 28) + 5, (1 << 30) + 7, maxRoot - 1, maxRoot} {
		sq := r * r
		for delta := int64(-4); delta <= 4; delta++ {
			v := int64(sq) + delta
			if v >= 0 {
				assertISqrtExact(t, v)
			}
		}
	}

	// Randomized equivalence against reference integer Newton loop across
	// small, near-2^53, and full 63-bit domains.
	rng := rand.New(rand.NewPCG(0x16a52550, 0x9e3779b97f4a7c15))
	for range 20_000 {
		assertISqrtExact(t, rng.Int64())
		assertISqrtExact(t, rng.Int64N(1_000_000))
		assertISqrtExact(t, two53+rng.Int64N(1<<20)-(1<<19))
	}
}

func TestQuantizeNonNegParity(t *testing.T) {
	halfMicro := 0.5 / float64(microScale)
	cases := []float64{
		0,
		math.Copysign(0, -1),
		math.SmallestNonzeroFloat64,
		math.Nextafter(halfMicro, 0),
		halfMicro,
		math.Nextafter(halfMicro, 1),
		1.5 / float64(microScale),
		math.Nextafter(1.5/float64(microScale), 0),
		math.Nextafter(1.5/float64(microScale), 1),
		2.5 / float64(microScale),
		math.Nextafter(2.5/float64(microScale), 0),
		0.25,
		0.5,
		0.9999994,
		0.9999995,
		math.Nextafter(1, 0),
		1,
		math.Nextafter(1, 2),
		1.5,
		quantizeFastLimit,
		math.Nextafter(quantizeFastLimit, 0),
		math.Nextafter(quantizeFastLimit, math.Inf(1)),
		quantizeFastLimit * 10,
		-math.SmallestNonzeroFloat64,
		-halfMicro,
		-0.5,
		-1,
		-quantizeFastLimit,
		-1e13,
		1e13,
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
	}
	// Probe every 0.5-ULP boundary around integer micro values across powers of two.
	for _, k := range []int64{0, 1, 2, 3, 7, 15, 31, 63, 127, 255, 1023, 65_535, 500_000, 999_999, 1_000_000, 1<<20 - 1, 1 << 20} {
		mid := (float64(k) + 0.5) / float64(microScale)
		cases = append(cases, math.Nextafter(mid, 0), mid, math.Nextafter(mid, math.Inf(1)))
	}
	for _, x := range cases {
		got := quantizeNonNeg(x)
		want := Quantize(x)
		if got != want {
			t.Errorf("quantizeNonNeg(%g [0x%x]) = %d, want %d", x, math.Float64bits(x), got, want)
		}
	}
	rng := rand.New(rand.NewPCG(0x2618c3, 0x9e3779b97f4a7c15))
	for range 20_000 {
		for _, x := range []float64{
			rng.Float64(),
			rng.Float64() * 100,
			rng.Float64() * quantizeFastLimit,
			-rng.Float64() * 100,
		} {
			if got, want := quantizeNonNeg(x), Quantize(x); got != want {
				t.Fatalf("quantizeNonNeg(%g [0x%x]) = %d, want %d", x, math.Float64bits(x), got, want)
			}
		}
	}
}
