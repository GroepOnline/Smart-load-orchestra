package webhook

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// retryAfterHeader is the standard HTTP header name for retry delay hints.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc9110#section-10.2.3
// checked: 2026-12-19
const retryAfterHeader = "Retry-After"

// RetryPolicy configures bounded full-jitter exponential backoff and Retry-After
// clamping for transient webhook delivery retries. All values are supplied from
// validated Class-C configuration with zero hardcoded defaults.
type RetryPolicy struct {
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	MaxRetryAfter  time.Duration
}

// Validate checks that every RetryPolicy bound is positive and consistent.
func (p RetryPolicy) Validate() error {
	if p.InitialBackoff <= 0 {
		return fmt.Errorf("webhook: retry initial backoff must be positive")
	}
	if p.MaxBackoff < p.InitialBackoff {
		return fmt.Errorf("webhook: retry max backoff %s must be >= initial backoff %s", p.MaxBackoff, p.InitialBackoff)
	}
	if p.MaxRetryAfter <= 0 {
		return fmt.Errorf("webhook: retry max retry-after must be positive")
	}
	return nil
}

func (p RetryPolicy) enabled() bool {
	return p.InitialBackoff > 0 && p.MaxBackoff >= p.InitialBackoff && p.MaxRetryAfter > 0
}

func (p RetryPolicy) expBackoffCap(attemptIdx int) time.Duration {
	if !p.enabled() {
		return 0
	}
	if attemptIdx <= 0 {
		return p.InitialBackoff
	}
	if attemptIdx > bits.LeadingZeros64(uint64(p.InitialBackoff))-1 { //nolint:gosec // p.InitialBackoff > 0 guaranteed by p.enabled()
		return p.MaxBackoff
	}
	return min(p.InitialBackoff<<uint(attemptIdx), p.MaxBackoff)
}

func (p RetryPolicy) clampRetryAfter(d time.Duration) time.Duration {
	if !p.enabled() || d <= 0 {
		return 0
	}
	if d > p.MaxRetryAfter {
		return p.MaxRetryAfter
	}
	return d
}

// nextDelay returns max(full_jitter_exponential_backoff, capped_retry_after)
// for zero-based retry gap attemptIdx.
func (p RetryPolicy) nextDelay(attemptIdx int, retryAfter time.Duration, randInt64N func(int64) int64) time.Duration {
	if !p.enabled() {
		return 0
	}
	capDelay := p.expBackoffCap(attemptIdx)
	var jittered time.Duration
	if capDelay > 0 {
		bound := int64(capDelay)
		if bound < math.MaxInt64 {
			bound++
		}
		jittered = time.Duration(randInt64N(bound))
	}
	cappedRA := p.clampRetryAfter(retryAfter)
	return max(jittered, cappedRA)
}

// worstCaseRemaining returns the maximum remaining retry backoff budget after
// completedAttempts have failed out of maxAttempts total attempts.
func (p RetryPolicy) worstCaseRemaining(completedAttempts, maxAttempts int) time.Duration {
	if !p.enabled() || completedAttempts >= maxAttempts {
		return 0
	}
	var total int64
	for idx := completedAttempts - 1; idx < maxAttempts-1; idx++ {
		wait := int64(max(p.expBackoffCap(idx), p.MaxRetryAfter))
		if wait > math.MaxInt64-total {
			return time.Duration(math.MaxInt64)
		}
		total += wait
	}
	return time.Duration(total)
}

// circuitOpenDecision checks whether err is an httpclient.ErrCircuitOpen whose
// cooldown exceeds the remaining retry budget. If abort is true, the caller
// must stop retrying immediately; otherwise minWait carries any circuit
// cooldown that fits inside the remaining budget.
func (p RetryPolicy) circuitOpenDecision(ctx context.Context, err error, remainingBudget time.Duration, now func() time.Time) (minWait time.Duration, abort bool) {
	var openErr *httpclient.CircuitOpenError
	if !errors.As(err, &openErr) {
		return 0, false
	}
	budget := remainingBudget
	if deadline, ok := ctx.Deadline(); ok {
		rem := max(deadline.Sub(now()), 0)
		if rem < budget {
			budget = rem
		}
	}
	if openErr.RetryIn > budget {
		return 0, true
	}
	return openErr.RetryIn, false
}

// parseRetryAfter parses an RFC 9110 Retry-After header value in either
// delta-seconds or HTTP-date form relative to now.
func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	if secs, ok := parseNonNegativeInt64(v); ok {
		if secs > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	}
	parsed, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	delay := max(parsed.Sub(now), 0)
	return delay, true
}

func parseNonNegativeInt64(s string) (int64, bool) {
	if s[0] == '-' {
		return 0, len(s) > 1 && strings.TrimLeft(s[1:], "0") == ""
	}
	if s[0] == '+' {
		s = s[1:]
	}
	if s == "" || s[0] < '0' || s[0] > '9' {
		return 0, false
	}
	var val uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if val > (math.MaxInt64-d)/10 {
			return 0, false
		}
		val = val*10 + d
	}
	return int64(val), true
}

func defaultRandInt64N(n int64) int64 {
	return rand.Int64N(n) //nolint:gosec // non-cryptographic jitter for retry backoff
}

func waitWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SubscriptionDispatcherOption configures optional behavior on a
// SubscriptionDispatcher at construction time.
type SubscriptionDispatcherOption func(*SubscriptionDispatcher) error

// WithRetryPolicy configures bounded full-jitter exponential backoff and
// Retry-After clamping for DeliverWithRetries and ReplaySubscription.
func WithRetryPolicy(policy RetryPolicy) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if err := policy.Validate(); err != nil {
			return err
		}
		d.retryPolicy = policy
		return nil
	}
}

// WithMaxDeliveryAttempts configures the maximum number of delivery attempts
// for ReplaySubscription when retrying transient failures.
func WithMaxDeliveryAttempts(maxAttempts int) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if maxAttempts < 1 {
			return fmt.Errorf("webhook: max delivery attempts must be positive")
		}
		d.maxDeliveryAttempts = maxAttempts
		return nil
	}
}
