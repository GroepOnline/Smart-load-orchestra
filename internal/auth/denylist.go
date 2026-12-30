package auth

import (
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"
)

// DefaultDenylistMaxEntries bounds in-memory revocation entries when callers do
// not specify a smaller cap.
const DefaultDenylistMaxEntries = 4096

// SubjectRevocationEntry stores the expiry and event timestamp for a subject
// revocation or resume watermark.
type SubjectRevocationEntry struct {
	ExpiresAt time.Time
	EventAt   time.Time
}

// RevocationSnapshot captures a point-in-time view of Valkey revocation state
// used to atomically hydrate or refresh a process-local RevocationDenylist.
type RevocationSnapshot struct {
	Epoch     int64
	StreamID  string
	Subjects  map[string]SubjectRevocationEntry
	ResumedAt map[string]SubjectRevocationEntry
	JTIs      map[string]time.Time
}

// RevocationDenylist tracks revoked JWT subjects (sub) and token IDs (jti) in
// bounded memory so offline JWT verification rejects suspended accounts before
// MaxTokenTTL expires.
type RevocationDenylist struct {
	mu         sync.RWMutex
	maxEntries int
	now        func() time.Time
	subjects   map[string]SubjectRevocationEntry
	resumedAt  map[string]SubjectRevocationEntry
	jtis       map[string]time.Time
}

// NewRevocationDenylist constructs a bounded in-memory revocation denylist.
// If maxEntries <= 0, DefaultDenylistMaxEntries is used.
func NewRevocationDenylist(maxEntries int, now func() time.Time) *RevocationDenylist {
	if maxEntries <= 0 {
		maxEntries = DefaultDenylistMaxEntries
	}
	if now == nil {
		now = clock.Now
	}
	return &RevocationDenylist{
		maxEntries: maxEntries,
		now:        now,
		subjects:   make(map[string]SubjectRevocationEntry, min(maxEntries, 64)),
		resumedAt:  make(map[string]SubjectRevocationEntry, min(maxEntries, 64)),
		jtis:       make(map[string]time.Time, min(maxEntries, 64)),
	}
}

// RevokeSubject marks sub as revoked until now + ttl and reports whether the
// revocation is active in the denylist.
func (d *RevocationDenylist) RevokeSubject(sub string, ttl time.Duration) bool {
	return d.RevokeSubjectAt(sub, ttl, time.Time{})
}

// RevokeSubjectAt marks sub as revoked until now + ttl while recording the
// originating event timestamp eventAt so older resume events cannot clear a
// newer suspension, and older suspensions cannot undo a newer resume.
func (d *RevocationDenylist) RevokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) bool {
	revoked, _ := d.revokeSubjectAt(sub, ttl, eventAt)
	return revoked
}

func (d *RevocationDenylist) revokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) (revoked, ok bool) {
	sub = strings.TrimSpace(sub)
	if d == nil || sub == "" || ttl <= 0 {
		return false, false
	}
	now := d.now()
	exp := now.Add(ttl)

	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked(now)
	if resumed, exists := d.resumedAt[sub]; exists && !eventAt.IsZero() && !resumed.EventAt.IsZero() && eventAt.Before(resumed.EventAt) {
		return false, true
	}
	if prev, exists := d.subjects[sub]; exists {
		if exp.After(prev.ExpiresAt) {
			prev.ExpiresAt = exp
		}
		if eventAt.After(prev.EventAt) {
			prev.EventAt = eventAt
		}
		d.subjects[sub] = prev
		delete(d.resumedAt, sub)
		return true, true
	}
	if !d.evictForIncomingSubjectLocked(exp) {
		return false, false
	}
	d.subjects[sub] = SubjectRevocationEntry{ExpiresAt: exp, EventAt: eventAt}
	delete(d.resumedAt, sub)
	return true, true
}

// RevokeJTI marks jti as revoked until now + ttl and reports whether the
// revocation is active in the denylist. A JTI revocation never evicts an
// active subject revocation.
func (d *RevocationDenylist) RevokeJTI(jti string, ttl time.Duration) bool {
	jti = strings.TrimSpace(jti)
	if d == nil || jti == "" || ttl <= 0 {
		return false
	}
	now := d.now()
	exp := now.Add(ttl)

	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked(now)
	if prev, ok := d.jtis[jti]; ok {
		if exp.After(prev) {
			d.jtis[jti] = exp
		}
		return true
	}
	if !d.evictForIncomingJTILocked(exp) {
		return false
	}
	d.jtis[jti] = exp
	return true
}

// UnrevokeSubject clears any active revocation entry for sub and reports
// whether an active entry was removed.
func (d *RevocationDenylist) UnrevokeSubject(sub string) bool {
	return d.UnrevokeSubjectAt(sub, 0, time.Time{})
}

// UnrevokeSubjectAt clears an active revocation entry for sub unless eventAt is
// strictly older than the active revocation's recorded event timestamp, and
// preserves a bounded resume watermark for ttl (or the cleared entry's remaining
// lifetime) so delayed older suspensions cannot re-suspend the account.
func (d *RevocationDenylist) UnrevokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) bool {
	cleared, _ := d.unrevokeSubjectAt(sub, ttl, eventAt)
	return cleared
}

func (d *RevocationDenylist) unrevokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) (cleared, ok bool) {
	sub = strings.TrimSpace(sub)
	if d == nil || sub == "" {
		return false, false
	}
	now := d.now()

	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked(now)
	entry, exists := d.subjects[sub]
	if exists && !eventAt.IsZero() && !entry.EventAt.IsZero() && eventAt.Before(entry.EventAt) {
		return false, true
	}
	if !eventAt.IsZero() {
		watermarkExp := entry.ExpiresAt
		if ttl > 0 {
			if candidate := now.Add(ttl); candidate.After(watermarkExp) {
				watermarkExp = candidate
			}
		}
		if watermarkExp.After(now) && !d.recordResumeWatermarkLocked(sub, watermarkExp, eventAt) {
			return false, false
		}
	}
	if exists {
		delete(d.subjects, sub)
	}
	return exists, true
}

func (d *RevocationDenylist) recordResumeWatermarkLocked(sub string, exp, eventAt time.Time) bool {
	if prev, exists := d.resumedAt[sub]; exists {
		if eventAt.Before(prev.EventAt) {
			return true
		}
		if exp.After(prev.ExpiresAt) {
			prev.ExpiresAt = exp
		}
		if eventAt.After(prev.EventAt) {
			prev.EventAt = eventAt
		}
		d.resumedAt[sub] = prev
		return true
	}
	if len(d.resumedAt) >= d.maxEntries {
		minKey, minExp, ok := earliestSubjectLocked(d.resumedAt)
		if !ok || !exp.After(minExp) {
			return false
		}
		delete(d.resumedAt, minKey)
	}
	d.resumedAt[sub] = SubjectRevocationEntry{ExpiresAt: exp, EventAt: eventAt}
	return true
}

// IsRevoked reports whether either sub or jti is actively revoked at the current time.
func (d *RevocationDenylist) IsRevoked(sub, jti string) bool {
	if d == nil {
		return false
	}
	sub = strings.TrimSpace(sub)
	jti = strings.TrimSpace(jti)
	if sub == "" && jti == "" {
		return false
	}
	now := d.now()

	d.mu.RLock()
	defer d.mu.RUnlock()
	if sub != "" {
		if entry, ok := d.subjects[sub]; ok && now.Before(entry.ExpiresAt) {
			return true
		}
	}
	if jti != "" {
		if exp, ok := d.jtis[jti]; ok && now.Before(exp) {
			return true
		}
	}
	return false
}

// isTokenRevoked reports whether tok's subject, jti, or OIDC sid claim is
// actively revoked in the denylist.
func (d *RevocationDenylist) isTokenRevoked(sub string, tok jwt.Token) bool {
	if d == nil {
		return false
	}
	jti, _ := tok.JwtID()
	if d.IsRevoked(sub, jti) {
		return true
	}
	if rawSID, ok := tok.Field("sid"); ok {
		if sid, ok := rawSID.(string); ok && sid != "" {
			return d.IsRevoked("", sid)
		}
	}
	return false
}

// isTokenRevokedInAny reports whether tok is revoked in any non-nil denylist.
func isTokenRevokedInAny(sub string, tok jwt.Token, denylists ...*RevocationDenylist) bool {
	for _, d := range denylists {
		if d != nil && d.isTokenRevoked(sub, tok) {
			return true
		}
	}
	return false
}

// Len returns the current number of tracked subject and jti entries.
func (d *RevocationDenylist) Len() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.subjects) + len(d.jtis)
}

// ReplaceSnapshot atomically replaces the in-memory revocation mirror with the
// unexpired entries from snap.
func (d *RevocationDenylist) ReplaceSnapshot(snap RevocationSnapshot) {
	if d == nil {
		return
	}
	now := d.now()
	subjects := make(map[string]SubjectRevocationEntry, len(snap.Subjects))
	for sub, entry := range snap.Subjects {
		if now.Before(entry.ExpiresAt) {
			subjects[sub] = entry
		}
	}
	resumedAt := make(map[string]SubjectRevocationEntry, len(snap.ResumedAt))
	for sub, entry := range snap.ResumedAt {
		if now.Before(entry.ExpiresAt) {
			resumedAt[sub] = entry
		}
	}
	jtis := make(map[string]time.Time, len(snap.JTIs))
	for jti, exp := range snap.JTIs {
		if now.Before(exp) {
			jtis[jti] = exp
		}
	}
	d.mu.Lock()
	d.subjects = subjects
	d.resumedAt = resumedAt
	d.jtis = jtis
	d.mu.Unlock()
}

func (d *RevocationDenylist) pruneLocked(now time.Time) {
	for k, entry := range d.subjects {
		if !now.Before(entry.ExpiresAt) {
			delete(d.subjects, k)
		}
	}
	for k, entry := range d.resumedAt {
		if !now.Before(entry.ExpiresAt) {
			delete(d.resumedAt, k)
		}
	}
	for k, exp := range d.jtis {
		if !now.Before(exp) {
			delete(d.jtis, k)
		}
	}
}

// evictForIncomingSubjectLocked ensures capacity for a new subject entry
// expiring at incomingExp. When at capacity, it evicts the earliest-expiring
// active entry (preferring JTI entries on ties) only if incomingExp expires
// strictly later, preserving longer-lived revocations.
func (d *RevocationDenylist) evictForIncomingSubjectLocked(incomingExp time.Time) bool {
	if len(d.subjects)+len(d.jtis) < d.maxEntries {
		return true
	}
	isSub, minKey, minExp, ok := d.earliestExpiryLocked()
	if !ok || !incomingExp.After(minExp) {
		return false
	}
	if isSub {
		delete(d.subjects, minKey)
	} else {
		delete(d.jtis, minKey)
	}
	return true
}

// evictForIncomingJTILocked ensures capacity for a new JTI entry expiring at
// incomingExp without ever evicting an active subject revocation.
func (d *RevocationDenylist) evictForIncomingJTILocked(incomingExp time.Time) bool {
	if len(d.subjects)+len(d.jtis) < d.maxEntries {
		return true
	}
	minKey, minExp, ok := earliestInMapLocked(d.jtis)
	if !ok || !incomingExp.After(minExp) {
		return false
	}
	delete(d.jtis, minKey)
	return true
}

func (d *RevocationDenylist) earliestExpiryLocked() (bool, string, time.Time, bool) {
	subKey, subExp, subOK := earliestSubjectLocked(d.subjects)
	jtiKey, jtiExp, jtiOK := earliestInMapLocked(d.jtis)
	if !subOK && !jtiOK {
		return false, "", time.Time{}, false
	}
	if !subOK || (jtiOK && !jtiExp.After(subExp)) {
		return false, jtiKey, jtiExp, true
	}
	return true, subKey, subExp, true
}

func earliestSubjectLocked(m map[string]SubjectRevocationEntry) (string, time.Time, bool) {
	var (
		found bool
		key   string
		minT  time.Time
	)
	for k, entry := range m {
		if !found || entry.ExpiresAt.Before(minT) {
			found, key, minT = true, k, entry.ExpiresAt
		}
	}
	return key, minT, found
}

func earliestInMapLocked(m map[string]time.Time) (string, time.Time, bool) {
	var (
		found bool
		key   string
		minT  time.Time
	)
	for k, exp := range m {
		if !found || exp.Before(minT) {
			found, key, minT = true, k, exp
		}
	}
	return key, minT, found
}
