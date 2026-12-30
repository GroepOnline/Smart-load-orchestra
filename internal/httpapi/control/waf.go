package control

import (
	"container/heap"
	"errors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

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
	if c.MaxEntries < 1 {
		return errors.New("httpapi control: WAF max entries must be positive")
	}
	return nil
}

// wafEntry is one tracked client key. It is stored once in the entries map and
// once in the order heap; index tracks its heap position so start updates can
// be repaired in O(log n).
type wafEntry struct {
	key   string
	start time.Time
	count int
	index int
}

// wafEntryHeap is a min-heap ordered by (start, key), matching the previous
// oldest-first, key-tie-break eviction semantics. Expiry sweeps pop from the
// root and stop at the first entry whose window has not expired.
type wafEntryHeap []*wafEntry

func (h wafEntryHeap) Len() int { return len(h) }

func (h wafEntryHeap) Less(i, j int) bool {
	if h[i].start.Equal(h[j].start) {
		return h[i].key < h[j].key
	}
	return h[i].start.Before(h[j].start)
}

func (h wafEntryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *wafEntryHeap) Push(x any) {
	entry, ok := x.(*wafEntry)
	if !ok {
		panic("wafEntryHeap: unexpected element type")
	}
	entry.index = len(*h)
	*h = append(*h, entry)
}

func (h *wafEntryHeap) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return entry
}

type wafRateLimiter struct {
	mu         sync.Mutex
	requests   int
	window     time.Duration
	maxEntries int
	now        func() time.Time
	entries    map[string]*wafEntry
	order      wafEntryHeap
	sweptAt    time.Time
}

func newWAFRateLimiter(cfg WAFConfig) *wafRateLimiter {
	now := cfg.Now
	if now == nil {
		now = clock.Now
	}
	start := now()
	return &wafRateLimiter{
		requests:   cfg.RateLimitRequests,
		window:     cfg.RateLimitWindow,
		maxEntries: cfg.MaxEntries,
		now:        now,
		entries:    make(map[string]*wafEntry),
		sweptAt:    start,
	}
}

func (l *wafRateLimiter) sweepExpired(now time.Time) {
	for len(l.order) > 0 {
		oldest := l.order[0]
		if now.Sub(oldest.start) < l.window {
			break
		}
		heap.Pop(&l.order)
		delete(l.entries, oldest.key)
	}
	l.sweptAt = now
}

func (l *wafRateLimiter) evictOldest() {
	if len(l.order) == 0 {
		return
	}
	oldest, ok := heap.Pop(&l.order).(*wafEntry)
	if !ok {
		return
	}
	delete(l.entries, oldest.key)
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
		entry = &wafEntry{key: key, start: now}
		l.entries[key] = entry
		heap.Push(&l.order, entry)
	} else if now.Sub(entry.start) >= l.window {
		entry.start = now
		entry.count = 0
		heap.Fix(&l.order, entry.index)
	}
	if entry.count >= l.requests {
		return false
	}
	entry.count++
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
