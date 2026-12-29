package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestHTTPHeartbeatPSIAndOutcomeLearning(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	capBody := map[string]any{"cpu_millis": 4000, "memory_bytes": 4096}

	// 1. Legacy heartbeat without PSI remains accepted (202).
	legacyBody := map[string]any{"available_slots": 2, "capacity": capBody}
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", legacyBody, map[string]string{"Idempotency-Key": "hb-legacy"})
	if rec.Code != 202 {
		t.Fatalf("legacy heartbeat status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Partial PSI must be rejected with 422.
	partialBody := map[string]any{
		"available_slots": 2,
		"capacity":        capBody,
		"cpu_avg10_micro": 5000000,
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", partialBody, map[string]string{"Idempotency-Key": "hb-partial"})
	if rec.Code != 422 {
		t.Fatalf("partial PSI heartbeat status=%d, want 422; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Out-of-range PSI must be rejected with 422.
	invalidRangeBody := map[string]any{
		"available_slots":    2,
		"capacity":           capBody,
		"cpu_avg10_micro":    100000001,
		"memory_avg10_micro": 1000000,
		"io_avg10_micro":     500000,
		"as_of_ms":           env.clock.Now().UnixMilli(),
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", invalidRangeBody, map[string]string{"Idempotency-Key": "hb-range"})
	if rec.Code != 422 {
		t.Fatalf("out-of-range PSI heartbeat status=%d, want 422; body=%s", rec.Code, rec.Body.String())
	}

	// 4. Valid PSI heartbeat persists all 4 PSI fields into {pool:<pid>}:sys:<sid>.
	asOf := env.clock.Now().UnixMilli()
	psiBody := map[string]any{
		"available_slots":    1,
		"capacity":           capBody,
		"cpu_avg10_micro":    15000000,
		"memory_avg10_micro": 6000000,
		"io_avg10_micro":     250000,
		"as_of_ms":           asOf,
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", psiBody, map[string]string{"Idempotency-Key": "hb-psi"})
	if rec.Code != 202 {
		t.Fatalf("valid PSI heartbeat status=%d body=%s", rec.Code, rec.Body.String())
	}

	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, asOf)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	if len(tel) != 1 {
		t.Fatalf("len(tel)=%d, want 1", len(tel))
	}
	got := tel[0]
	if got.PSI.CPUAvg10 != 15000000 || got.PSI.MemoryAvg10 != 6000000 || got.PSI.IOAvg10 != 250000 || got.PSI.AsOfMs != asOf {
		t.Fatalf("persisted PSI=%+v, want cpu=15000000 mem=6000000 io=250000 as_of=%d", got.PSI, asOf)
	}

	// 5. Seed assignment learning decay rates, then claim and complete an attempt;
	// verify terminal outcome folds latency/cost/failure into LearnState.
	if err := env.entities.RecordPoolSystemAssignment(ctx, poolID, sysID, "att_seed", domain.HandoffJITEphemeral, ilb.Quantize(0.25), ilb.Quantize(0.10), asOf); err != nil {
		t.Fatal(err)
	}
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-learn"})
	if rec.Code != 200 {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)
	compBody := map[string]any{
		"exit_code":            0,
		"completion_id":        attemptID + ":completion",
		"measured_duration_ms": 420,
		"measured_usage":       3,
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/"+attemptID+"/complete", compBody, map[string]string{
		"Idempotency-Key": "complete-learn",
		"X-Fence-Token":   fence,
	})
	if rec.Code != 200 {
		t.Fatalf("complete status=%d body=%s", rec.Code, rec.Body.String())
	}

	afterTel, err := env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	learn := afterTel[0].Learn
	if learn.LatencyMicro <= 0 {
		t.Fatalf("expected positive LatencyMicro after completion, got %+v", learn)
	}
	if learn.CostMicro <= 0 {
		t.Fatalf("expected positive CostMicro after completion, got %+v", learn)
	}
	if learn.ErrStreak != 0 {
		t.Fatalf("expected ErrStreak=0 after succeeded completion, got %d", learn.ErrStreak)
	}
}

type failOnIdemCommitPin struct {
	redisstore.SlotClientProvider
	commitErr error
}

func (f failOnIdemCommitPin) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if script != nil && script.Name == "control_idem_commit" {
		return nil, f.commitErr
	}
	return f.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

func TestCompleteAttemptCommitFailureDoesNotRecordOutcomeLearning(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-commit-fail", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatalf("ClaimLease: %v", err)
	}

	commitBoom := errors.New("idempotency commit boom")
	idemStore, err := redisstore.NewIdempotencyStore(failOnIdemCommitPin{
		SlotClientProvider: env.svc.deps.Slots,
		commitErr:          commitBoom,
	}, env.clock, redisstore.Pin{})
	if err != nil {
		t.Fatalf("NewIdempotencyStore: %v", err)
	}
	env.svc.deps.Idempotency = idemStore

	dur := int64(350)
	usage := int64(2)
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken,
		1, "failed", "", &usage, &dur, nil,
		"complete-commit-fail", []byte(`{"exit_code":1}`),
	)
	if !errors.Is(err, commitBoom) {
		t.Fatalf("CompleteAttemptWithOutcomeClass error=%v, want %v", err, commitBoom)
	}

	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	if len(tel) != 1 {
		t.Fatalf("len(tel)=%d, want 1", len(tel))
	}
	if tel[0].Learn.HasOutcome || tel[0].Learn.LatencyMicro != 0 || tel[0].Learn.LastOutcomeMs != 0 {
		t.Fatalf("expected no outcome learning recorded when idempotency commit fails, got %+v", tel[0].Learn)
	}
	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	c, err := env.svc.deps.Slots.Cmdable(ctx, sysKey)
	if err != nil {
		t.Fatal(err)
	}
	rawLearn, err := c.HMGet(ctx, sysKey, "learn_last_outcome_attempt", "learn_has_outcome", "learn_err_streak").Result()
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range rawLearn {
		if v != nil {
			t.Fatalf("expected outcome learning hash field %d to be unset after commit failure, got %v", i, v)
		}
	}
}
