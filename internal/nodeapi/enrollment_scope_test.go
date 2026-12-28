package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

func TestEnrollmentSubjectOwnershipAndLegacyFailClosed(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()

	hOwner := testHandler(t, env, "node-alpha")
	hOther := testHandler(t, env, "node-beta")
	hEmpty := testHandler(t, env, "")

	enrollBody := map[string]any{
		"capabilities": []string{"linux"},
		"resources":    map[string]any{"cpu_millis": 1000, "memory_bytes": 1024},
	}

	// Empty principal subject must fail closed on POST /v1/node/enroll.
	rec := doJSON(t, hEmpty, http.MethodPost, "/v1/node/enroll", enrollBody, map[string]string{"Idempotency-Key": "empty-sub"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("empty subject enroll status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
	assertProblemCode(t, rec.Body.Bytes(), "ERR_SUBJECT_MISMATCH")

	// Owner enrolls successfully and persists enrolling_subject.
	rec = doJSON(t, hOwner, http.MethodPost, "/v1/node/enroll", enrollBody, map[string]string{"Idempotency-Key": "owner-key"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("owner enroll status=%d body=%s, want 201", rec.Code, rec.Body.String())
	}
	var created domain.Registration
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.EnrollingSubject != "node-alpha" {
		t.Fatalf("created enrolling_subject=%q, want node-alpha", created.EnrollingSubject)
	}

	// Owner can poll its own registration status.
	rec = doJSON(t, hOwner, http.MethodGet, "/v1/node/enroll/"+created.ID+"/status", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("owner status=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	var polled domain.Registration
	if err := json.Unmarshal(rec.Body.Bytes(), &polled); err != nil {
		t.Fatal(err)
	}
	if polled.ID != created.ID || polled.EnrollingSubject != "node-alpha" {
		t.Fatalf("polled=%+v, want id=%s enrolling_subject=node-alpha", polled, created.ID)
	}

	// Different subject receives HTTP 403 ERR_SUBJECT_MISMATCH.
	rec = doJSON(t, hOther, http.MethodGet, "/v1/node/enroll/"+created.ID+"/status", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-owner status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
	assertProblemCode(t, rec.Body.Bytes(), "ERR_SUBJECT_MISMATCH")

	// Empty subject receives HTTP 403 ERR_SUBJECT_MISMATCH on status poll.
	rec = doJSON(t, hEmpty, http.MethodGet, "/v1/node/enroll/"+created.ID+"/status", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("empty subject status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
	assertProblemCode(t, rec.Body.Bytes(), "ERR_SUBJECT_MISMATCH")

	// Missing registration returns HTTP 404 for authenticated caller.
	rec = doJSON(t, hOwner, http.MethodGet, "/v1/node/enroll/reg_missing/status", nil, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing reg status=%d body=%s, want 404", rec.Code, rec.Body.String())
	}

	// Legacy registration without enrolling_subject fails closed with HTTP 403 ERR_SUBJECT_MISMATCH.
	legacyID := env.id(t, domain.KindRegistration)
	now := env.clock.Now().UTC()
	legacy := domain.Registration{
		Envelope:     domain.Envelope{ID: legacyID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		Capabilities: []string{"linux"},
	}
	legacyRaw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRegistration, legacyRaw); err != nil {
		t.Fatal(err)
	}
	rec = doJSON(t, hOwner, http.MethodGet, "/v1/node/enroll/"+legacyID+"/status", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("legacy reg status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
	assertProblemCode(t, rec.Body.Bytes(), "ERR_SUBJECT_MISMATCH")

	// Direct service calls also fail closed on empty/mismatched subjects.
	if _, _, _, err := env.svc.EnrollNode(ctx, "", "k", []byte(`{}`), []string{"linux"}, domain.Resources{CPUMillis: 1, MemoryBytes: 1}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("service empty subject EnrollNode err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "", created.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("service empty subject GetEnrollment err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "node-beta", created.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("service mismatched GetEnrollment err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "node-alpha", legacyID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("service legacy GetEnrollment err=%v, want ErrForbidden", err)
	}
}

func TestEnrollmentIdempotencyScopedPerSubjectSequentialAndConcurrent(t *testing.T) {
	env := newNodeTestEnv(t)

	// Include colons in subjects to prove collision-safe scoping before ":" + idemKey.
	hA := testHandler(t, env, "tenant:a")
	hB := testHandler(t, env, "tenant:a:b")

	payloadSame := map[string]any{
		"capabilities": []string{"linux"},
		"resources":    map[string]any{"cpu_millis": 2000, "memory_bytes": 4096},
	}
	payloadDiff := map[string]any{
		"capabilities": []string{"linux", "arm64"},
		"resources":    map[string]any{"cpu_millis": 4000, "memory_bytes": 8192},
	}

	// Sequential: two subjects share the same Idempotency-Key and identical payload.
	recA := doJSON(t, hA, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "rollout-1"})
	recB := doJSON(t, hB, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "rollout-1"})
	if recA.Code != http.StatusCreated || recB.Code != http.StatusCreated {
		t.Fatalf("sequential same-payload statuses=(%d, %d), want (201, 201)", recA.Code, recB.Code)
	}
	var regA, regB domain.Registration
	if err := json.Unmarshal(recA.Body.Bytes(), &regA); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(recB.Body.Bytes(), &regB); err != nil {
		t.Fatal(err)
	}
	if regA.ID == regB.ID {
		t.Fatalf("distinct subjects replayed same registration ID %q", regA.ID)
	}
	if regA.EnrollingSubject != "tenant:a" || regB.EnrollingSubject != "tenant:a:b" {
		t.Fatalf("unexpected subjects: (%q, %q)", regA.EnrollingSubject, regB.EnrollingSubject)
	}

	// Sequential: two subjects share an Idempotency-Key with differing payloads (no 422).
	recA2 := doJSON(t, hA, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "rollout-diff"})
	recB2 := doJSON(t, hB, http.MethodPost, "/v1/node/enroll", payloadDiff, map[string]string{"Idempotency-Key": "rollout-diff"})
	if recA2.Code != http.StatusCreated || recB2.Code != http.StatusCreated {
		t.Fatalf("sequential diff-payload statuses=(%d, %d), want (201, 201)", recA2.Code, recB2.Code)
	}

	// Delimiter ambiguity: pairs that would collide under naive subject+":"+idemKey
	// concatenation ("tenant:a" + ":" + "b:rollout" == "tenant:a:b" + ":" + "rollout")
	// must remain isolated under SHA-256 subject scoping.
	recAmbA := doJSON(t, hA, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "b:rollout"})
	recAmbB := doJSON(t, hB, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "rollout"})
	if recAmbA.Code != http.StatusCreated || recAmbB.Code != http.StatusCreated {
		t.Fatalf("colon-ambiguity statuses=(%d, %d), want (201, 201)", recAmbA.Code, recAmbB.Code)
	}
	var regAmbA, regAmbB domain.Registration
	if err := json.Unmarshal(recAmbA.Body.Bytes(), &regAmbA); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(recAmbB.Body.Bytes(), &regAmbB); err != nil {
		t.Fatal(err)
	}
	if regAmbA.ID == regAmbB.ID {
		t.Fatalf("colon-ambiguity pair collided on registration ID %q", regAmbA.ID)
	}
	if regAmbA.EnrollingSubject != "tenant:a" || regAmbB.EnrollingSubject != "tenant:a:b" {
		t.Fatalf("colon-ambiguity subjects mismatch: (%q, %q)", regAmbA.EnrollingSubject, regAmbB.EnrollingSubject)
	}

	// Same subject retrying with the same Idempotency-Key and payload replays its own record.
	recAReplay := doJSON(t, hA, http.MethodPost, "/v1/node/enroll", payloadSame, map[string]string{"Idempotency-Key": "rollout-1"})
	if recAReplay.Code != http.StatusCreated {
		t.Fatalf("replay status=%d body=%s, want 201", recAReplay.Code, recAReplay.Body.String())
	}
	var regAReplay domain.Registration
	if err := json.Unmarshal(recAReplay.Body.Bytes(), &regAReplay); err != nil {
		t.Fatal(err)
	}
	if regAReplay.ID != regA.ID || regAReplay.EnrollingSubject != "tenant:a" {
		t.Fatalf("replay=%+v, want id=%s subject=tenant:a", regAReplay, regA.ID)
	}

	// Concurrent: two distinct subjects send the same Idempotency-Key simultaneously (no 409/422).
	var wg sync.WaitGroup
	results := make([]domain.Registration, 2)
	codes := make([]int, 2)
	handlers := []http.Handler{testHandler(t, env, "fleet:node-1"), testHandler(t, env, "fleet:node-2")}
	payloads := []map[string]any{payloadSame, payloadDiff}
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec := doJSON(t, handlers[idx], http.MethodPost, "/v1/node/enroll", payloads[idx], map[string]string{"Idempotency-Key": "concurrent-rollout"})
			codes[idx] = rec.Code
			if rec.Code == http.StatusCreated {
				_ = json.Unmarshal(rec.Body.Bytes(), &results[idx])
			}
		}(i)
	}
	wg.Wait()
	if codes[0] != http.StatusCreated || codes[1] != http.StatusCreated {
		t.Fatalf("concurrent statuses=%v, want [201 201]", codes)
	}
	if results[0].ID == "" || results[1].ID == "" || results[0].ID == results[1].ID {
		t.Fatalf("concurrent distinct subjects produced colliding IDs: %q and %q", results[0].ID, results[1].ID)
	}
	if results[0].EnrollingSubject != "fleet:node-1" || results[1].EnrollingSubject != "fleet:node-2" {
		t.Fatalf("concurrent subjects mismatch: %q, %q", results[0].EnrollingSubject, results[1].EnrollingSubject)
	}
}

func assertProblemCode(t *testing.T, raw []byte, wantCode string) {
	t.Helper()
	var prob problem.Problem
	if err := json.Unmarshal(raw, &prob); err != nil {
		t.Fatalf("decode problem %q: %v", string(raw), err)
	}
	if prob.Code != wantCode {
		t.Fatalf("problem code=%q, want %q (body=%s)", prob.Code, wantCode, string(raw))
	}
}
