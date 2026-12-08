package control

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

const defaultWAFMaxEntries = 10000

// WAFConfig carries Class-C HTTP protection policy. There are no built-in
// thresholds: production must inject body and rate limits explicitly.
type WAFConfig struct {
	MaxBodyBytes      int64
	RateLimitRequests int
	RateLimitWindow   time.Duration
	MaxEntries        int
	Now               func() time.Time
}

func (c WAFConfig) validate() error {
	if c.MaxBodyBytes < 1 {
		return errors.New("httpapi control: WAF max body bytes must be positive")
	}
	if c.RateLimitRequests < 1 {
		return errors.New("httpapi control: WAF rate limit requests must be positive")
	}
	if c.RateLimitWindow < time.Millisecond {
		return errors.New("httpapi control: WAF rate limit window must be at least 1ms")
	}
	if c.MaxEntries < 0 {
		return errors.New("httpapi control: WAF max entries must not be negative")
	}
	return nil
}

type wafWindow struct {
	start time.Time
	count int
}

type wafRateLimiter struct {
	mu         sync.Mutex
	requests   int
	window     time.Duration
	maxEntries int
	now        func() time.Time
	entries    map[string]wafWindow
	sweptAt    time.Time
}

func newWAFRateLimiter(cfg WAFConfig) *wafRateLimiter {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	maxEntries := cfg.MaxEntries
	if maxEntries == 0 {
		maxEntries = defaultWAFMaxEntries
	}
	start := now()
	return &wafRateLimiter{
		requests:   cfg.RateLimitRequests,
		window:     cfg.RateLimitWindow,
		maxEntries: maxEntries,
		now:        now,
		entries:    make(map[string]wafWindow),
		sweptAt:    start,
	}
}

func (l *wafRateLimiter) sweepExpired(now time.Time) {
	for entryKey, entry := range l.entries {
		if now.Sub(entry.start) >= l.window {
			delete(l.entries, entryKey)
		}
	}
	l.sweptAt = now
}

func (l *wafRateLimiter) evictOldest() {
	var oldestKey string
	var oldest wafWindow
	first := true
	for entryKey, entry := range l.entries {
		if first || entry.start.Before(oldest.start) || (entry.start.Equal(oldest.start) && entryKey < oldestKey) {
			oldestKey = entryKey
			oldest = entry
			first = false
		}
	}
	if !first {
		delete(l.entries, oldestKey)
	}
}

func (l *wafRateLimiter) ensureCapacity(now time.Time) {
	if len(l.entries) < l.maxEntries {
		return
	}
	l.sweepExpired(now)
	for len(l.entries) >= l.maxEntries {
		l.evictOldest()
	}
}

func (l *wafRateLimiter) allow(key string) bool {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.sweptAt) >= l.window {
		l.sweepExpired(now)
	}
	entry, exists := l.entries[key]
	if !exists {
		l.ensureCapacity(now)
	}
	if entry.start.IsZero() || now.Sub(entry.start) >= l.window {
		entry = wafWindow{start: now}
	}
	if entry.count >= l.requests {
		l.entries[key] = entry
		return false
	}
	entry.count++
	l.entries[key] = entry
	return true
}

func clientKey(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil && host != "" {
		return host
	}
	return remoteAddr
}

func rejectWAF(w http.ResponseWriter, r *http.Request, status int, code controlsvc.ErrorCode, detail string) {
	ProblemErrorHandler(w, r, &controlsvc.ControlError{
		Code:       code,
		StatusHint: status,
		Title:      http.StatusText(status),
		Detail:     detail,
	})
}

type wafMiddleware struct {
	next    http.Handler
	maxBody int64
	limiter *wafRateLimiter
	window  time.Duration
}

// NewWAFMiddleware bounds request bodies and applies a fixed-window per-client
// rate limit before authentication or strict-server decoding.
func NewWAFMiddleware(cfg WAFConfig, next http.Handler) (http.Handler, error) {
	if next == nil {
		return nil, errors.New("httpapi control: WAF next handler is required")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &wafMiddleware{
		next:    next,
		maxBody: cfg.MaxBodyBytes,
		limiter: newWAFRateLimiter(cfg),
		window:  cfg.RateLimitWindow,
	}, nil
}

func (m *wafMiddleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !m.limiter.allow(clientKey(r.RemoteAddr)) {
		w.Header().Set("Retry-After", retryAfterSeconds(m.window))
		rejectWAF(w, r, http.StatusTooManyRequests, controlsvc.ErrCodeRateLimited, "rate limit exceeded")
		return
	}
	if r.Body != nil && r.ContentLength != 0 {
		if r.ContentLength > m.maxBody {
			rejectWAF(w, r, http.StatusRequestEntityTooLarge, controlsvc.ErrCodeBadRequest, "request body exceeds configured limit")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, m.maxBody)
	}
	m.next.ServeHTTP(w, r)
}

func retryAfterSeconds(window time.Duration) string {
	seconds := int64(window / time.Second)
	if window%time.Second != 0 {
		seconds++
	}
	return strconv.FormatInt(seconds, 10)
}
