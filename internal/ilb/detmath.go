package ilb

import (
	"math"
	"math/bits"
)

// microScale is the fixed-point resolution used throughout the ILB: every
// score, weight, decay factor and bandit count is quantized to integer micro
// units so the pipeline is reproducible bit-for-bit on amd64 and arm64.
const microScale int64 = 1_000_000

// ln2Micro is ln(2) expressed in micro units (0.693147180559945…).
const ln2Micro int64 = 693_147

// rejectedScoreMicro orders rejected candidates strictly behind every scored
// candidate regardless of how negative a hysteresis penalty pushes a score.
const rejectedScoreMicro = math.MinInt64

// roundHalfAwayOffset is math.Nextafter(0.5, 0) = 0.5 - 2^-54. Under IEEE-754
// round-to-nearest-even, int64(y + roundHalfAwayOffset) is bit-for-bit
// identical to int64(math.Round(y)) for every finite y in [0, 2^52), and
// int64(y - roundHalfAwayOffset) is identical for every finite y in (-2^52, 0].
const roundHalfAwayOffset = 0.49999999999999994 // 0x1.fffffffffffffp-2

// quantizeFastLimit bounds the fast quantization path so |x * microScale| <=
// 1e15 < 2^52, staying strictly inside the exact half-away-from-zero domain.
const quantizeFastLimit = 1e9

// Quantize converts a unitless coefficient into fixed-point micro units at an
// explicit rounding boundary.
func Quantize(x float64) int64 {
	v := math.Round(mul(x, float64(microScale)))
	switch {
	case math.IsNaN(v):
		return 0
	case v >= float64(math.MaxInt64):
		return math.MaxInt64
	case v <= float64(math.MinInt64):
		return math.MinInt64
	default:
		return int64(v)
	}
}

// quantizeNonNeg converts a non-negative finite value within
// [0, quantizeFastLimit] into micro units using a fast path bit-for-bit
// identical to Quantize while preserving the FMA boundary via an explicit
// float64(a * b) conversion. Negative, out-of-range, infinite, or NaN inputs
// fall back to Quantize.
func quantizeNonNeg(x float64) int64 {
	if x >= 0 && x <= quantizeFastLimit {
		return int64(float64(x*float64(microScale)) + roundHalfAwayOffset)
	}
	return Quantize(x)
}

// Dequantize converts fixed-point micro units back to float64. The division
// is correctly rounded IEEE-754, hence identical on every architecture.
func Dequantize(micro int64) float64 {
	return float64(micro) / float64(microScale)
}

// ScoreMicro converts a floating score into its final quantized form. This is
// the single rounding boundary between the float scoring pipeline and the
// integer world the rest of the system compares and ranks on.
func ScoreMicro(score float64) int64 {
	return Quantize(score)
}

// mul returns a*b. The explicit float64 conversion forces the product to be
// rounded before callers can add it to anything, which blocks the compiler
// from fusing the multiply into a fused-multiply-add (FMA) — the one floating
// point operation whose result legitimately differs between amd64 and arm64.
func mul(a, b float64) float64 {
	return float64(a * b)
}

// mulMicro multiplies two fixed-point quantities: (a*b)/microScale. Pure
// integer math, deterministic by construction.
func mulMicro(a, b int64) int64 {
	negative := (a < 0) != (b < 0)
	var ua, ub uint64
	if a < 0 {
		ua = uint64(-(a + 1)) + 1 //nolint:gosec // range-checked deterministic integer arithmetic
	} else {
		ua = uint64(a)
	}
	if b < 0 {
		ub = uint64(-(b + 1)) + 1 //nolint:gosec // range-checked deterministic integer arithmetic
	} else {
		ub = uint64(b)
	}
	hi, lo := bits.Mul64(ua, ub)
	var q uint64
	if hi == 0 {
		q = lo / uint64(microScale)
	} else {
		limit := uint64(math.MaxInt64)
		if negative {
			limit++
		}
		if hi < uint64(microScale) {
			value, _ := bits.Div64(hi, lo, uint64(microScale))
			q = min(value, limit)
		} else {
			q = limit
		}
	}
	if negative {
		return -int64(q) //nolint:gosec // range-checked deterministic integer arithmetic
	}
	return int64(q) //nolint:gosec // range-checked deterministic integer arithmetic
}

// UpdateEWMA computes next = gamma*prev + (1-gamma)*sample with gamma already
// quantized. Both products pass through mul so neither can fuse into the final
// addition; the sum is then re-quantized at an explicit rounding boundary.
func UpdateEWMA(prevMicro, sampleMicro, gammaMicro int64) int64 {
	gamma := Dequantize(gammaMicro)
	decayed := mul(gamma, Dequantize(prevMicro))
	innovation := mul(float64(1)-gamma, Dequantize(sampleMicro))
	return Quantize(decayed + innovation)
}

// UpdatePeakEWMA is the peak-holding EWMA variant: it attacks upward jumps
// immediately and decays downward at the EWMA rate, so it tracks the recent
// worst-case of a latency or pressure signal.
func UpdatePeakEWMA(prevMicro, sampleMicro, gammaMicro int64) int64 {
	next := UpdateEWMA(prevMicro, sampleMicro, gammaMicro)
	if sampleMicro > next {
		return sampleMicro
	}
	return next
}

// DecayCounts applies one discounted-UCB1 discount round to a stored
// assignment count: count <- gamma * count in fixed point. The caller applies
// it to every arm in the pool once per decision round before incrementing the
// winner, which keeps the update ordered and replayable.
func DecayCounts(assignmentsMicro, gammaMicro int64) int64 {
	return mulMicro(assignmentsMicro, gammaMicro)
}

// lnMicro returns ln(x/microScale) in micro units for x > 0, computed with
// integer math only: 2^k range reduction into [1,2) followed by the atanh
// series 2*(z + z^3/3 + z^5/5 + ...) with z = (x-1)/(x+1) <= 1/3. No floats,
// so identical on every architecture.
func lnMicro(x int64) int64 {
	if x <= 0 {
		return 0
	}
	negate := false
	if x < microScale {
		// ln(x) = -ln(1/x); 1/x expressed in the same fixed point.
		x = microScale * microScale / x
		negate = true
	}
	var k int64
	for x >= 2*microScale {
		x /= 2
		k++
	}
	z := (x - microScale) * microScale / (x + microScale)
	z2 := mulMicro(z, z)
	term := z
	var acc int64
	for i := int64(1); i < 200 && term != 0; i += 2 {
		acc += term / i
		term = mulMicro(term, z2)
	}
	out := 2*acc + k*ln2Micro
	if negate {
		return -out
	}
	return out
}

// isqrt returns floor(sqrt(n)) for n >= 0 using hardware-assisted IEEE-754
// sqrt followed by exact uint64 correction so results are bit-for-bit
// identical across amd64 and arm64 for every int64 in [0, math.MaxInt64].
func isqrt(n int64) int64 {
	if n < 2 {
		if n < 0 {
			return 0
		}
		return n
	}
	u := uint64(n)
	r := uint64(math.Sqrt(float64(u)))
	// Since u <= math.MaxInt64, r <= 3037000499 and (r+1)^2 < 2^64,
	// so r*r and (r+1)*(r+1) never overflow uint64.
	for r*r > u {
		r--
	}
	for (r+1)*(r+1) <= u {
		r++
	}
	return int64(r) //nolint:gosec // range-checked deterministic integer arithmetic
}

// sqrtMicro returns sqrt(x/microScale) in micro units, i.e. floor of the
// integer square root of x*microScale.
func sqrtMicro(x int64) int64 {
	if x <= 0 {
		return 0
	}
	if x > math.MaxInt64/microScale {
		x = math.MaxInt64 / microScale
	}
	return isqrt(x * microScale)
}

// ucb1BonusMicroForLog returns the discounted-UCB1 exploration bonus
// mu * sqrt(2*ln(total) / n) in micro units given a precomputed lnMicro(total).
// Never-played arms (n <= 0) are scored at the largest representable ratio so
// they dominate until sampled, matching the classic UCB1 convention.
func ucb1BonusMicroForLog(nMicro, ln, muMicro int64) int64 {
	if muMicro <= 0 {
		return 0
	}
	if ln <= 0 {
		return 0
	}
	n := nMicro
	if n <= 0 {
		n = 1
	}
	ratio := min(2*ln*microScale/n, math.MaxInt64/microScale)
	return mulMicro(muMicro, sqrtMicro(ratio))
}
