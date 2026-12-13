package nodeapi

import (
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestValidateAttemptReplayAuthorizationBoundaries(t *testing.T) {
	const nowMs = int64(1_000)
	exactFence := int64(7)
	base := Attempt{
		ID:               "att_test",
		SystemID:         "sys_holder",
		FenceToken:       exactFence,
		LeaseExpiresAtMs: 2_000,
		State:            domain.AttemptRunning,
	}
	marshal := func(att Attempt) []byte {
		t.Helper()
		body, err := json.Marshal(att)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	record := func(body []byte) redisstore.IdempotencyRecord {
		return redisstore.IdempotencyRecord{Outcome: redisstore.IdemReplay, StatusCode: 200, Body: body}
	}

	for name, tc := range map[string]struct {
		recordBody       []byte
		before           func() Attempt
		sysID            string
		fence            *int64
		requireLiveLease bool
		wantErr          bool
	}{
		"exact live replay accepted": {
			recordBody:       marshal(base),
			before:           func() Attempt { return base },
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
		},
		"current holder mismatch rejected": {
			recordBody: marshal(base),
			before: func() Attempt {
				att := base
				att.SystemID = "sys_other"
				return att
			},
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
		"caller fence mismatch rejected": {
			recordBody:       marshal(base),
			before:           func() Attempt { return base },
			sysID:            base.SystemID,
			fence:            func() *int64 { fence := exactFence + 1; return &fence }(),
			requireLiveLease: true,
			wantErr:          true,
		},
		"stored response fence mismatch rejected": {
			recordBody: marshal(func() Attempt {
				att := base
				att.FenceToken++
				return att
			}()),
			before:           func() Attempt { return base },
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
		"expired live lease rejected": {
			recordBody: marshal(base),
			before: func() Attempt {
				att := base
				att.LeaseExpiresAtMs = nowMs
				return att
			},
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
		"terminal state rejected for lease extending replay": {
			recordBody: marshal(base),
			before: func() Attempt {
				att := base
				att.State = domain.AttemptSucceeded
				return att
			},
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
		"terminal completion replay does not require live lease": {
			recordBody: marshal(func() Attempt {
				att := base
				att.State = domain.AttemptSucceeded
				att.LeaseExpiresAtMs = nowMs
				return att
			}()),
			before: func() Attempt {
				att := base
				att.State = domain.AttemptSucceeded
				att.LeaseExpiresAtMs = nowMs
				return att
			},
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: false,
		},
		"stored response attempt mismatch rejected": {
			recordBody: marshal(func() Attempt {
				att := base
				att.ID = "att_other"
				return att
			}()),
			before:           func() Attempt { return base },
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
		"malformed stored response rejected": {
			recordBody:       []byte(`{"id":`),
			before:           func() Attempt { return base },
			sysID:            base.SystemID,
			fence:            &exactFence,
			requireLiveLease: true,
			wantErr:          true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateAttemptReplay(record(tc.recordBody), tc.before(), tc.sysID, tc.fence, tc.requireLiveLease, nowMs)
			if tc.wantErr && err == nil {
				t.Fatal("expected replay validation error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected replay validation error: %v", err)
			}
		})
	}
}
