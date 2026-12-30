package auth

import "time"

// RevocationChangeOp identifies the mutation encoded in a {auth}:revocation:changes stream entry.
type RevocationChangeOp string

const (
	// RevocationOpSubjectSet records a subject revocation upsert (and resume-watermark removal).
	RevocationOpSubjectSet RevocationChangeOp = "sub_set"
	// RevocationOpSubjectDel records a subject unrevocation and/or resume-watermark update.
	RevocationOpSubjectDel RevocationChangeOp = "sub_del"
	// RevocationOpJTISet records a JTI/SID revocation upsert.
	RevocationOpJTISet RevocationChangeOp = "jti_set"
)

// RevocationChange represents one incremental mutation read from {auth}:revocation:changes.
type RevocationChange struct {
	ID              string
	Epoch           int64
	Op              RevocationChangeOp
	Key             string
	ExpiresAt       time.Time
	EventAt         time.Time
	Cleared         bool
	HasResume       bool
	ResumeExpiresAt time.Time
	ResumeEventAt   time.Time
	EvictedKey      string
	EvictedType     string
}

// ApplyDelta applies incremental revocation mutations in place under d.mu.Lock()
// without reallocating the subjects, resumedAt, or jtis maps. It enforces eventAt
// ordering and prunes expired entries.
func (d *RevocationDenylist) ApplyDelta(events []RevocationChange) {
	if d == nil || len(events) == 0 {
		return
	}
	now := d.now()

	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range events {
		d.applyChangeLocked(&events[i], now)
	}
	d.pruneLocked(now)
}

func (d *RevocationDenylist) applyChangeLocked(ev *RevocationChange, now time.Time) {
	if ev.EvictedKey != "" {
		switch ev.EvictedType {
		case "sub":
			delete(d.subjects, ev.EvictedKey)
		case "jti":
			delete(d.jtis, ev.EvictedKey)
		case "res":
			delete(d.resumedAt, ev.EvictedKey)
		}
	}

	switch ev.Op {
	case RevocationOpSubjectSet:
		d.applySubjectSetLocked(ev, now)
	case RevocationOpSubjectDel:
		d.applySubjectDelLocked(ev, now)
	case RevocationOpJTISet:
		d.applyJTISetLocked(ev, now)
	}
}

func (d *RevocationDenylist) applySubjectSetLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" {
		return
	}
	if !now.Before(ev.ExpiresAt) {
		if prev, exists := d.subjects[ev.Key]; exists && !now.Before(prev.ExpiresAt) {
			delete(d.subjects, ev.Key)
		}
		return
	}
	if resumed, exists := d.resumedAt[ev.Key]; exists && now.Before(resumed.ExpiresAt) &&
		!ev.EventAt.IsZero() && !resumed.EventAt.IsZero() && ev.EventAt.Before(resumed.EventAt) {
		return
	}
	if prev, exists := d.subjects[ev.Key]; exists && now.Before(prev.ExpiresAt) {
		if ev.ExpiresAt.After(prev.ExpiresAt) {
			prev.ExpiresAt = ev.ExpiresAt
		}
		if ev.EventAt.After(prev.EventAt) {
			prev.EventAt = ev.EventAt
		}
		d.subjects[ev.Key] = prev
	} else {
		d.subjects[ev.Key] = SubjectRevocationEntry{
			ExpiresAt: ev.ExpiresAt,
			EventAt:   ev.EventAt,
		}
	}
	delete(d.resumedAt, ev.Key)
}

func (d *RevocationDenylist) applySubjectDelLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" {
		return
	}
	if ev.Cleared {
		if entry, exists := d.subjects[ev.Key]; exists {
			if ev.EventAt.IsZero() || entry.EventAt.IsZero() || !ev.EventAt.Before(entry.EventAt) {
				delete(d.subjects, ev.Key)
			}
		}
	}
	if ev.HasResume && now.Before(ev.ResumeExpiresAt) {
		d.applyResumeWatermarkDeltaLocked(ev, now)
	}
}

func (d *RevocationDenylist) applyResumeWatermarkDeltaLocked(ev *RevocationChange, now time.Time) {
	prev, exists := d.resumedAt[ev.Key]
	if !exists || !now.Before(prev.ExpiresAt) {
		d.resumedAt[ev.Key] = SubjectRevocationEntry{
			ExpiresAt: ev.ResumeExpiresAt,
			EventAt:   ev.ResumeEventAt,
		}
		return
	}
	if !ev.ResumeEventAt.IsZero() && !prev.EventAt.IsZero() && ev.ResumeEventAt.Before(prev.EventAt) {
		return
	}
	if ev.ResumeExpiresAt.After(prev.ExpiresAt) {
		prev.ExpiresAt = ev.ResumeExpiresAt
	}
	if ev.ResumeEventAt.After(prev.EventAt) {
		prev.EventAt = ev.ResumeEventAt
	}
	d.resumedAt[ev.Key] = prev
}

func (d *RevocationDenylist) applyJTISetLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" || !now.Before(ev.ExpiresAt) {
		return
	}
	if prev, exists := d.jtis[ev.Key]; !exists || !now.Before(prev) || ev.ExpiresAt.After(prev) {
		d.jtis[ev.Key] = ev.ExpiresAt
	}
}
