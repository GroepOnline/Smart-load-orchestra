package github

import (
	"container/list"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Verification failures returned by VerifySignature and VerifyRequest.
// Callers match them with errors.Is.
var (
	ErrMissingSignature   = errors.New("missing X-Hub-Signature-256 header")
	ErrMalformedSignature = errors.New("malformed X-Hub-Signature-256 header")
	ErrSignatureMismatch  = errors.New("webhook signature mismatch")
	ErrMissingSecret      = errors.New("webhook secret is empty")
)

// VerifySignature authenticates payload against the X-Hub-Signature-256
// header value ("sha256=<hex HMAC-SHA256>") using secret. The comparison
// is constant-time; missing, malformed and mismatched signatures are
// rejected with distinct sentinel errors. An empty secret fails closed.
func VerifySignature(payload []byte, signatureHeader string, secret []byte) error {
	if len(secret) == 0 {
		return ErrMissingSecret
	}
	sig := strings.TrimSpace(signatureHeader)
	if sig == "" {
		return ErrMissingSignature
	}
	hexDigest, ok := strings.CutPrefix(sig, signatureScheme)
	if !ok {
		return ErrMalformedSignature
	}
	mac, err := hex.DecodeString(hexDigest)
	if err != nil || len(mac) != sha256.Size {
		return ErrMalformedSignature
	}
	sum := hmac.New(sha256.New, secret)
	if _, err := sum.Write(payload); err != nil {
		return fmt.Errorf("compute webhook signature: %w", err)
	}
	if !hmac.Equal(sum.Sum(nil), mac) {
		return ErrSignatureMismatch
	}
	return nil
}

// VerifyRequest reads r.Body, verifies the X-Hub-Signature-256 signature
// and returns the raw payload for downstream processing. Body size limits
// belong to the serving layer; the payload is returned unparsed.
func VerifyRequest(r *http.Request, secret []byte) ([]byte, error) {
	payload, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fmt.Errorf("read webhook body: %w", err)
	}
	if err := VerifySignature(payload, r.Header.Get(HeaderSignature256), secret); err != nil {
		return nil, err
	}
	return payload, nil
}

// EventType returns the X-GitHub-Event header value.
func EventType(r *http.Request) string {
	return r.Header.Get(HeaderEvent)
}

// DeliveryID returns the X-GitHub-Delivery header value.
func DeliveryID(r *http.Request) string {
	return r.Header.Get(HeaderDeliveryID)
}

// DeliveryDeduper is the idempotency port for X-GitHub-Delivery IDs.
// Implementations must be safe for concurrent use.
type DeliveryDeduper interface {
	// Claim records deliveryID and reports whether it was already claimed.
	// A true result means the delivery is a duplicate and must be skipped.
	Claim(deliveryID string) (duplicate bool)
}

// MemoryDeduper is a thread-safe in-memory DeliveryDeduper. Entries expire
// ttl after their first claim. At capacity the oldest claim is evicted.
// It suits single-node deployments and tests; clustered
// deployments should back the port with the shared store.
type MemoryDeduper struct {
	ttl        time.Duration
	now        func() time.Time
	mu         sync.Mutex
	seen       map[string]time.Time
	order      list.List
	maxEntries int
}

// NewMemoryDeduper returns a deduper that expires entries ttl after their
// first claim. clock supplies the current time and must be non-nil.
func NewMemoryDeduper(ttl time.Duration, maxEntries int, clock domain.Clock) (*MemoryDeduper, error) {
	if ttl <= 0 || maxEntries <= 0 {
		return nil, errors.New("deduper TTL and capacity must be positive")
	}
	if clock == nil {
		return nil, errors.New("deduper clock is required")
	}
	return &MemoryDeduper{
		ttl:        ttl,
		maxEntries: maxEntries,
		now:        clock.Now,
		seen:       make(map[string]time.Time),
	}, nil
}

// Claim implements DeliveryDeduper. An empty delivery ID cannot be
// deduplicated and always reports a new delivery.
func (d *MemoryDeduper) Claim(deliveryID string) bool {
	if deliveryID == "" {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.now()
	for entry := d.order.Front(); entry != nil; entry = d.order.Front() {
		id := entry.Value.(string)
		if now.Before(d.seen[id]) {
			break
		}
		delete(d.seen, id)
		d.order.Remove(entry)
	}
	if _, ok := d.seen[deliveryID]; ok {
		return true
	}
	if len(d.seen) == d.maxEntries {
		entry := d.order.Front()
		delete(d.seen, entry.Value.(string))
		d.order.Remove(entry)
	}
	d.seen[deliveryID] = now.Add(d.ttl)
	d.order.PushBack(deliveryID)
	return false
}
