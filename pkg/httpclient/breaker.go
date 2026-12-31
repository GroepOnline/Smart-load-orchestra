package httpclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ErrCircuitOpen reports that the circuit breaker for a destination is open:
// recent attempts failed and requests are short-circuited until the cooldown
// elapses. Callers can test for it with errors.Is and treat it as a transient
// outbound failure (back off and retry later) instead of retrying against a
// dependency that is known to be unhealthy.
var ErrCircuitOpen = errors.New("httpclient: circuit breaker open")

// BreakerState is the circuit state for one destination.
type BreakerState int

const (
	// StateClosed passes requests through and counts consecutive failures.
	StateClosed BreakerState = iota
	// StateOpen rejects requests until the cooldown expires.
	StateOpen
	// StateHalfOpen admits a bounded number of probe requests to test recovery.
	StateHalfOpen
)

// String renders the state for logs and diagnostics.
func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return fmt.Sprintf("BreakerState(%d)", int(s))
	}
}

// BreakerConfig tunes a Breaker. Every field is required and validated by
// NewBreaker; DefaultBreakerConfig provides transport defaults.
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive qualifying failures that
	// opens the circuit. Must be >= 1.
	FailureThreshold int
	// OpenDuration is the initial cooldown while the circuit is open. Must be
	// positive.
	OpenDuration time.Duration
	// MaxOpenDuration caps the exponential cooldown growth after failed
	// half-open probes. Must be >= OpenDuration.
	MaxOpenDuration time.Duration
	// HalfOpenProbes is the number of concurrent probe requests admitted once
	// the cooldown expires and the circuit becomes half-open. Must be >= 1.
	HalfOpenProbes int
}

// DefaultBreakerConfig returns resilience defaults for outbound HTTP
// dependencies: five consecutive failures open the circuit for ten seconds,
// each failed recovery doubles the cooldown up to two minutes, and one probe at
// a time tests recovery. These are transport defaults, not platform policy:
// callers that treat breaker timings as configuration can pass their own
// validated BreakerConfig to WithCircuitBreaker.
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		FailureThreshold: 5,
		OpenDuration:     10 * time.Second,
		MaxOpenDuration:  2 * time.Minute,
		HalfOpenProbes:   1,
	}
}

func (c BreakerConfig) validate() error {
	switch {
	case c.FailureThreshold < 1:
		return fmt.Errorf("httpclient: breaker failure threshold must be >= 1 (got %d)", c.FailureThreshold)
	case c.OpenDuration <= 0:
		return fmt.Errorf("httpclient: breaker open duration must be positive (got %s)", c.OpenDuration)
	case c.MaxOpenDuration < c.OpenDuration:
		return fmt.Errorf("httpclient: breaker max open duration %s is below open duration %s", c.MaxOpenDuration, c.OpenDuration)
	case c.HalfOpenProbes < 1:
		return fmt.Errorf("httpclient: breaker half-open probes must be >= 1 (got %d)", c.HalfOpenProbes)
	}
	return nil
}

// Breaker is a per-destination circuit breaker for outbound HTTP calls. It is
// safe for concurrent use.
//
// Each destination (request URL host) has an independent state machine:
//
//	closed    -> requests pass through; consecutive failures are counted
//	open      -> requests fail fast with ErrCircuitOpen until the cooldown ends
//	half-open -> a bounded number of probes test whether the dependency recovered
//
// A successful probe closes the circuit and resets the failure count. A failed
// probe reopens it with a doubled cooldown, capped at MaxOpenDuration. Client
// errors (4xx other than 408/429) and redirects do not count as dependency
// failures. Transport errors do count, including deadline expiry: a dependency
// that cannot answer within the caller's budget is unhealthy. Only a caller
// cancellation is inconclusive, because it says nothing about the dependency.
type Breaker struct {
	cfg  BreakerConfig
	now  func() time.Time
	mu   sync.Mutex
	dest map[string]*destination
}

type destination struct {
	state    BreakerState
	failures int
	openedAt time.Time
	openFor  time.Duration
	probes   int
	// epoch increments on every state transition so a completion that raced
	// with a transition can never corrupt the new state.
	epoch uint64
}

// permit is the right to attempt one request against a destination. epoch
// pins the completion to the state generation that admitted it.
type permit struct {
	key   string
	epoch uint64
	probe bool
}

type outcome int

const (
	outcomeSuccess outcome = iota
	outcomeFailure
	outcomeInconclusive
)

func systemNow() time.Time {
	return time.Now() //nolint:forbidigo // default wall clock for pkg/httpclient circuit breaker
}

// NewBreaker builds a Breaker with production timing.
func NewBreaker(cfg BreakerConfig) (*Breaker, error) {
	return newBreaker(cfg, systemNow)
}

func newBreaker(cfg BreakerConfig, now func() time.Time) (*Breaker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if now == nil {
		return nil, errors.New("httpclient: breaker clock is required")
	}
	return &Breaker{
		cfg:  cfg,
		now:  now,
		dest: make(map[string]*destination),
	}, nil
}

// State reports the current circuit state for a destination without creating
// an entry. Unknown destinations are closed.
func (b *Breaker) State(key string) BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	if d := b.dest[key]; d != nil {
		return d.state
	}
	return StateClosed
}

// destinationKey scopes breaker state to scheme and host:port so one failing
// dependency endpoint cannot short-circuit calls to healthy ones.
func destinationKey(req *http.Request) string {
	if req == nil || req.URL == nil {
		return ""
	}
	if req.URL.Host != "" {
		if req.URL.Scheme != "" {
			return req.URL.Scheme + "://" + req.URL.Host
		}
		return req.URL.Host
	}
	return req.URL.Scheme
}

// admit decides whether a request may proceed; a rejected request gets a
// *CircuitOpenError with the remaining cooldown when one is known.
func (b *Breaker) admit(key string) (permit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.dest[key]
	if d == nil {
		d = &destination{state: StateClosed}
		b.dest[key] = d
	}
	now := b.now()
	if d.state == StateOpen {
		if remaining := d.openedAt.Add(d.openFor).Sub(now); remaining > 0 {
			return permit{}, &CircuitOpenError{Key: key, RetryIn: remaining}
		}
		d.state = StateHalfOpen
		d.probes = 0
		d.epoch++
	}
	if d.state == StateHalfOpen {
		if d.probes >= b.cfg.HalfOpenProbes {
			return permit{}, &CircuitOpenError{Key: key}
		}
		d.probes++
		return permit{key: key, epoch: d.epoch, probe: true}, nil
	}
	return permit{key: key, epoch: d.epoch}, nil
}

// complete records the result of an admitted request. Results from an older
// state generation are ignored.
func (b *Breaker) complete(p permit, result outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.dest[p.key]
	if d == nil || d.epoch != p.epoch {
		return
	}
	if p.probe && d.probes > 0 {
		d.probes--
	}
	switch result {
	case outcomeSuccess:
		// A success in the closed state must not invalidate concurrently
		// admitted requests; only a state transition starts a new generation.
		if d.state != StateClosed {
			d.epoch++
		}
		d.state = StateClosed
		d.failures = 0
		d.openFor = 0
		d.probes = 0
	case outcomeFailure:
		if d.state == StateHalfOpen {
			d.failures = b.cfg.FailureThreshold
		} else {
			d.failures++
		}
		if d.failures >= b.cfg.FailureThreshold {
			b.open(d)
		}
	case outcomeInconclusive:
		// Probe budget released above; the state machine is unchanged.
	}
}

// open trips the circuit and applies exponential cooldown growth capped at
// MaxOpenDuration.
func (b *Breaker) open(d *destination) {
	// Cap before doubling: multiplying first can overflow time.Duration for a
	// large but valid MaxOpenDuration and turn the cooldown negative, which
	// would make the circuit half-open again immediately.
	switch {
	case d.openFor == 0:
		d.openFor = b.cfg.OpenDuration
	case d.openFor >= b.cfg.MaxOpenDuration/2:
		d.openFor = b.cfg.MaxOpenDuration
	default:
		d.openFor *= 2
	}
	d.state = StateOpen
	d.openedAt = b.now()
	d.probes = 0
	d.failures = b.cfg.FailureThreshold
	d.epoch++
}

// classify maps one exchange to a breaker outcome.
//
// A caller cancellation is inconclusive: the caller abandoned the request and
// that says nothing about the dependency. A deadline is not a cancellation. It
// means the dependency did not answer within the budget, which is exactly the
// symptom a breaker exists to short-circuit, and it arrives here from two
// places: http.Client.Timeout, which installs its own deadline on the request
// context, and callers that bound the whole call (the node client's failover
// budget, the Checks client timeout). Counting only cancellations would leave
// the breaker blind to every hanging or blackholed dependency.
func classify(ctx context.Context, res *http.Response, err error) outcome {
	if err != nil {
		if isCallerCancellation(ctx, err) {
			return outcomeInconclusive
		}
		return outcomeFailure
	}
	if res == nil {
		return outcomeInconclusive
	}
	if isDependencyFailure(res.StatusCode) {
		return outcomeFailure
	}
	return outcomeSuccess
}

// isCallerCancellation reports whether err means the caller abandoned the
// request. Deadline expiry is deliberately not a cancellation: it is the
// dependency failing to answer in time, and the breaker must count it.
func isCallerCancellation(ctx context.Context, err error) bool {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return !errors.Is(ctxErr, context.DeadlineExceeded)
		}
	}
	return errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// isDependencyFailure reports whether a response status indicates a struggling
// dependency. 5xx, 429 Too Many Requests and 408 Request Timeout are transient
// and count; other 4xx responses are client errors that retrying cannot fix.
func isDependencyFailure(status int) bool {
	return status >= 500 || status == http.StatusTooManyRequests || status == http.StatusRequestTimeout
}

// CircuitOpenError is returned when the breaker rejects a request. It matches
// ErrCircuitOpen with errors.Is.
type CircuitOpenError struct {
	Key     string
	RetryIn time.Duration
}

func (e *CircuitOpenError) Error() string {
	if e.RetryIn > 0 {
		return fmt.Sprintf("%v for %q: retry in %s", ErrCircuitOpen, e.Key, e.RetryIn)
	}
	return fmt.Sprintf("%v for %q", ErrCircuitOpen, e.Key)
}

// Is makes errors.Is(err, ErrCircuitOpen) work for wrapped and direct values.
func (e *CircuitOpenError) Is(target error) bool { return target == ErrCircuitOpen }
