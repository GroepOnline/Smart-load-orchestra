package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestEntityStoreJobAdmissionDirectLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	payload := json.RawMessage(`{"id":"` + id + `","revision":1,"tenant_id":"t1","state":"queued"}`)
	if err := env.entities.CreateJobAdmission(ctx, payload, "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	updated := json.RawMessage(`{"id":"` + id + `","revision":2,"tenant_id":"t1","state":"active"}`)
	rev, err := env.entities.SaveJobAdmission(ctx, updated, 1, "t1", "queued", "active")
	if err != nil || rev != 2 {
		t.Fatalf("SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if _, err := env.entities.SaveJobAdmission(ctx, updated, 0, "t1", "queued", "active"); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveJobAdmission zero revision err=%v", err)
	}
	if _, err := env.entities.SaveJobAdmission(ctx, updated, 1, "", "queued", "active"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveJobAdmission empty tenant err=%v", err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 2, "t1", "active"); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 0, "t1", "active"); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveJobAdmission zero revision err=%v", err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 2, "", "active"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("RemoveJobAdmission empty tenant err=%v", err)
	}
}

func TestJobConcurrencyScriptKeyValidation(t *testing.T) {
	if _, _, err := jobConcurrencyScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid JSON err=%v, want ErrBadInput", err)
	}
	key, enabled, err := jobConcurrencyScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FB0"}`))
	if err != nil || enabled || key == "" {
		t.Fatalf("missing concurrency key=%q enabled=%v err=%v", key, enabled, err)
	}
	payload := func(repo string, repositoryID int64, group string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"impact":{"repo":%q,"repository_id":%d,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, repo, repositoryID, group))
	}
	missingID := json.RawMessage(`{"impact":{"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"group","cancel_in_progress":true}}}}`)
	for name, raw := range map[string]json.RawMessage{
		"negative repository id": payload("GroepOnline/cloudflare", -1, "group"),
		"unsafe repository id":   payload("GroepOnline/cloudflare", 9007199254740992, "group"),
		"empty group":            payload("GroepOnline/cloudflare", 1001, ""),
		"group whitespace":       payload("GroepOnline/cloudflare", 1001, "group "),
		"group non ascii":        payload("GroepOnline/cloudflare", 1001, "groep€"),
	} {
		if _, _, err := jobConcurrencyScriptKey(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	legacyMissing, legacyMissingEnabled, err := jobConcurrencyScriptKey(missingID)
	if err != nil || !legacyMissingEnabled {
		t.Fatalf("legacy missing repository id key enabled=%v err=%v", legacyMissingEnabled, err)
	}
	legacyZero, legacyZeroEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 0, "group"))
	if err != nil || !legacyZeroEnabled || legacyZero != legacyMissing {
		t.Fatalf("zero repository id does not preserve legacy occupancy key missing=%q zero=%q err=%v", legacyMissing, legacyZero, err)
	}
	for name, raw := range map[string]json.RawMessage{
		"missing repository id": missingID,
		"zero repository id":    payload("GroepOnline/cloudflare", 0, "group"),
	} {
		if _, _, err := jobConcurrencyScriptKeyForAdmission(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("admission %s err=%v, want ErrBadInput", name, err)
		}
	}
	first, firstEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19"))
	if err != nil || !firstEnabled {
		t.Fatalf("valid key enabled=%v err=%v", firstEnabled, err)
	}
	renamed, renamedEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/renamed-cloudflare", 1001, "deployment verifier ci-19"))
	if err != nil || !renamedEnabled || first != renamed {
		t.Fatalf("same exact repository id keys first=%q renamed=%q enabled=%v/%v err=%v", first, renamed, firstEnabled, renamedEnabled, err)
	}
	contradictory, contradictoryEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 2002, "deployment verifier ci-19"))
	if err != nil || !contradictoryEnabled || first == contradictory {
		t.Fatalf("different exact repository ids collide first=%q contradictory=%q enabled=%v/%v err=%v", first, contradictory, firstEnabled, contradictoryEnabled, err)
	}
}

func TestEntityStoreJobAdmissionConcurrencyGuard(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB0"
	conflictID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB1"
	releasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB2"
	removeID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB3"
	removeReleasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB4"
	journalID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB5"
	journalReleasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB6"

	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(conflictID, "groepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("same normalized group err=%v, want ErrConcurrencyConflict", err)
	}

	terminal := payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 2, "succeeded")
	if rev, err := env.entities.SaveJobAdmission(ctx, terminal, 1, "t1", "queued", "none"); err != nil || rev != 2 {
		t.Fatalf("terminal SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(releasedID, "GroepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after terminal release: %v", err)
	}

	if err := env.entities.CreateJobAdmission(ctx, payload(removeID, "GroepOnline/cloudflare", "remove-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, removeID, 1, "t1", "queued"); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(removeReleasedID, "GroepOnline/cloudflare", "REMOVE-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after delete release: %v", err)
	}

	if err := env.entities.CreateJobAdmission(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_release"}`)
	if rev, err := env.entities.SaveJobAdmissionWithJournal(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 2, "failed"), 1, "t1", "queued", "none", "mut_job_concurrency_release", journal, time.Minute, ""); err != nil || rev != 2 {
		t.Fatalf("journal terminal save rev=%d err=%v", rev, err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(journalReleasedID, "GroepOnline/cloudflare", "JOURNAL-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after journal release: %v", err)
	}
}

func TestDecodeJobConcurrencyPendingBoundaries(t *testing.T) {
	if pending, err := decodeJobConcurrencyPending(""); err != nil || len(pending) != 0 {
		t.Fatalf("empty pending=%+v err=%v", pending, err)
	}
	pending, err := decodeJobConcurrencyPending(`[{"id":"job_a","since_ms":1},{"id":"job_b","since_ms":2}]`)
	if err != nil || len(pending) != 2 || pending[0].ID != "job_a" || pending[1].ID != "job_b" {
		t.Fatalf("valid pending=%+v err=%v", pending, err)
	}
	for name, raw := range map[string]string{
		"malformed json":  `[{`,
		"empty id":        `[{"id":"","since_ms":1}]`,
		"negative millis": `[{"id":"job_a","since_ms":-1}]`,
		"unsafe millis":   `[{"id":"job_a","since_ms":9007199254740992}]`,
		"duplicate id":    `[{"id":"job_a","since_ms":1},{"id":"job_a","since_ms":2}]`,
	} {
		if _, err := decodeJobConcurrencyPending(raw); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("%s err=%v, want ErrConcurrencyConflict", name, err)
		}
	}
}

func TestEntityStoreJobConcurrencyLoadAndPromote(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string, cancel bool) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":%t}}}}`, id, revision, state, repo, group, cancel))
	}
	mutation := func(id, repo, group string, cancel bool) JobSupersedeMutation {
		return JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, repo, group, 2, "cancelled", cancel))}
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE0"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	repo := "GroepOnline/cloudflare"
	group := "Deployment verifier CI-19"
	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(replacementID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, []JobSupersedeMutation{mutation(firstID, repo, group, true)}); err != nil {
		t.Fatalf("replacement admission: %v", err)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, "deployment verifier ci-19")
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != replacementID || state.Pending[0].SinceMS < 0 {
		t.Fatalf("pre-promotion state=%+v", state)
	}
	promoted, err := env.entities.PromoteJobConcurrency(ctx, 1001, "DEPLOYMENT VERIFIER CI-19")
	if err != nil || promoted != replacementID {
		t.Fatalf("promoted=%q err=%v, want %q", promoted, err, replacementID)
	}
	state, err = env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != replacementID || len(state.Pending) != 0 {
		t.Fatalf("post-promotion state=%+v", state)
	}
	if promoted, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); err != nil || promoted != "" {
		t.Fatalf("repeat promote=%q err=%v, want empty", promoted, err)
	}
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 0, group); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed load identity err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed promote identity err=%v, want ErrBadInput", err)
	}
	concurrencyKey := ""
	for key, fields := range env.fake.db {
		if strings.HasPrefix(key, "{tenant:ctl-job}:conc:") && fields["holder"] == replacementID {
			concurrencyKey = key
			break
		}
	}
	if concurrencyKey == "" {
		t.Fatal("replacement concurrency holder key not found")
	}
	env.fake.db[concurrencyKey]["holder"] = ""
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("empty holder load err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("empty holder promote err=%v, want ErrConcurrencyConflict", err)
	}
	env.fake.db[concurrencyKey]["holder"] = replacementID
	env.fake.db[concurrencyKey]["pending"] = fmt.Sprintf(`[{"id":%q,"since_ms":1}]`, replacementID)
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("holder-pending overlap load err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("holder-pending overlap promote err=%v, want ErrConcurrencyConflict", err)
	}
}

func TestEntityStoreJobMutationJournalLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	payload := json.RawMessage(`{"id":"` + id + `","revision":1,"tenant_id":"t1","state":"queued"}`)
	if err := env.entities.CreateJobAdmission(ctx, payload, "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	updated := json.RawMessage(`{"id":"` + id + `","revision":2,"tenant_id":"t1","state":"active"}`)
	journal := json.RawMessage(`{"mutation_id":"mut_job_1"}`)
	rev, err := env.entities.SaveJobAdmissionWithJournal(ctx, updated, 1, "t1", "queued", "active", "mut_job_1", journal, time.Minute, "")
	if err != nil || rev != 2 {
		t.Fatalf("SaveJobAdmissionWithJournal rev=%d err=%v", rev, err)
	}
	pending, err := env.entities.PendingEntityJournals(ctx, domain.KindJob, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("job pending=%d err=%v", len(pending), err)
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_job_2"}`)
	if err := env.entities.RemoveJobAdmissionWithJournal(ctx, id, 2, "t1", "active", "mut_job_2", removeJournal, time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	got, err := env.entities.LoadEntityJournal(ctx, domain.KindJob, "mut_job_2")
	if err != nil || string(got) != string(removeJournal) {
		t.Fatalf("job remove journal=%s err=%v", got, err)
	}
}

func TestEntityStoreJobAdmissionAtomicSupersede(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	mutation := func(id, repo, group string) JobSupersedeMutation {
		return JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, repo, group, 2, "cancelled"))}
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC0"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC1"
	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, []JobSupersedeMutation{mutation(firstID, "GroepOnline/cloudflare", "atomic")}); err != nil {
		t.Fatalf("atomic supersede: %v", err)
	}
	oldRaw, rev, err := env.entities.Load(ctx, domain.KindJob, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 2 || !strings.Contains(string(oldRaw), `"state":"cancelled"`) {
		t.Fatalf("superseded rev=%d payload=%s", rev, oldRaw)
	}
	staleMutation := mutation(replacementID, "GroepOnline/cloudflare", "atomic")
	staleMutation.IfMatch = 99
	rejectedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC2"
	if err := env.entities.CreateJobAdmission(ctx, payload(rejectedID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, []JobSupersedeMutation{staleMutation}); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("stale supersede err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindJob, rejectedID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial replacement exists after stale supersede err=%v", err)
	}
}

func TestValidateJobSupersedeMutationsBoundaries(t *testing.T) {
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FD0"
	supersededID := "job_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	validPayload := fmt.Sprintf(`{"id":%q,"revision":2,"tenant_id":"t1","state":"cancelled"}`, supersededID)
	valid := JobSupersedeMutation{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: validPayload}
	if err := validateJobSupersedeMutations("t1", id, []JobSupersedeMutation{valid}); err != nil {
		t.Fatalf("valid mutation: %v", err)
	}
	for name, mutations := range map[string][]JobSupersedeMutation{
		"empty id":            {{ID: "", IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"admitted id":         {{ID: id, IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"tenant mismatch":     {{ID: supersededID, IfMatch: 1, TenantID: "other", Payload: validPayload}},
		"zero revision":       {{ID: supersededID, IfMatch: 0, TenantID: "t1", Payload: validPayload}},
		"overflow revision":   {{ID: supersededID, IfMatch: math.MaxInt64, TenantID: "t1", Payload: validPayload}},
		"empty payload":       {{ID: supersededID, IfMatch: 1, TenantID: "t1"}},
		"invalid payload":     {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: `{`}},
		"payload id mismatch": {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: fmt.Sprintf(`{"id":%q}`, id)}},
		"duplicate":           {valid, valid},
	} {
		if err := validateJobSupersedeMutations("t1", id, mutations); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	if err := validateJobSupersedeMutations("", id, []JobSupersedeMutation{valid}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenant err=%v, want ErrBadInput", err)
	}
}

func TestMigrateLegacyJobConcurrencyWithFakeStore(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FE9"
	repo, group := "GroepOnline/cloudflare", "fake migration"
	payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, repo, group))
	if err := env.entities.Create(ctx, domain.KindJob, payload); err != nil {
		t.Fatal(err)
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(repo, group)
	if err != nil {
		t.Fatal(err)
	}
	client, err := env.pin.Cmdable(ctx, legacyKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, legacyKey, "holder", id).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := env.entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("fake migration: %v", err)
	}
	if report.MigratedGroups != 1 || report.MigratedLegacyKeys != 1 {
		t.Fatalf("migration report=%+v, want one group/key", report)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != id {
		t.Fatalf("exact occupancy=%+v err=%v, want migrated holder", state, err)
	}
}

func TestMigrateLegacyJobConcurrencyReportExcludesConcurrentlyDrainedGroup(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F30"
	repo, group := "GroepOnline/cloudflare", "concurrently drained migration"
	seedFakeMigrationJob(t, env.entities, jobID, 1001, repo, group, "queued")
	legacyKey := fakeMigrationLegacyKey(repo, group)
	seedFakeMigrationOccupancy(t, env.entities, legacyKey, "holder", jobID)
	exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
	if err != nil {
		t.Fatal(err)
	}
	drained := false
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if drained || len(args) < 2 || !strings.EqualFold(args[0], "EVALSHA") || !strings.EqualFold(args[1], ControlJobConcurrencyMigrateLegacy.SHA) {
			return
		}
		drained = true
		delete(env.fake.db, legacyKey)
		env.fake.db[exactKey] = map[string]string{"holder": jobID}
	}
	env.fake.mu.Unlock()

	report, err := env.entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("concurrently drained migration: %v", err)
	}
	if !drained {
		t.Fatal("test did not reach the migration script boundary")
	}
	if report.MigratedGroups != 0 || report.MigratedLegacyKeys != 0 {
		t.Fatalf("migration report=%+v, want no migrated groups/keys after concurrent drain", report)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != jobID {
		t.Fatalf("exact occupancy=%+v err=%v, want converged holder", state, err)
	}
}
