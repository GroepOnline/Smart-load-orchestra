//go:build integration

package control

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

func jobConcurrencyRedisOptions(addr string) *redis.Options {
	return &redis.Options{
		Addr: addr,
		// Match chef-server's supported Valkey configuration. In particular,
		// disabling unsupported maintenance-notification negotiation avoids a
		// go-redis handshake race when concurrent pinned admissions cold-start.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
}

type jobConcurrencyClock struct{}

func (jobConcurrencyClock) Now() time.Time { return time.Now().UTC() }

func TestRedisJobAdmissionConcurrencyGuard(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}

	ctx := context.Background()
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "groepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("same normalized group err=%v, want ErrConcurrencyConflict", err)
	}
	if rev, err := entities.SaveJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 2, "succeeded"), 1, "t1", "queued", "none"); err != nil || rev != 2 {
		t.Fatalf("terminal SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after terminal release: %v", err)
	}

	journalID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_integration"}`)
	if rev, err := entities.SaveJobAdmissionWithJournal(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 2, "succeeded"), 1, "t1", "queued", "none", "mut_job_concurrency_integration", journal, time.Minute, ""); err != nil || rev != 2 {
		t.Fatalf("journal terminal save rev=%d err=%v", rev, err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "JOURNAL-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after journal terminal release: %v", err)
	}

	removeID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(removeID, "GroepOnline/cloudflare", "remove-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_remove"}`)
	if err := entities.RemoveJobAdmissionWithJournal(ctx, removeID, 1, "t1", "queued", "mut_job_concurrency_remove", removeJournal, time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "REMOVE-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after journal delete release: %v", err)
	}
}

func TestRedisJobAdmissionWorkflowConcurrencyQueuePolicy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id, repo, group string, revision int, state string, cancel bool) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":%t}}}}`, id, revision, state, repo, group, cancel))
	}
	mutation := func(id, repo, group string, cancel bool) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, repo, group, 2, "cancelled", cancel))}
	}

	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "workflow queue policy"
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, repo, group, 1, "queued", false), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 0 {
		t.Fatalf("initial state=%+v err=%v, want first holder", state, err)
	}

	secondID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(secondID, repo, group, 1, "queued", false), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("cancel-in-progress=false admission behind holder: %v", err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 1 || state.Pending[0].ID != secondID {
		t.Fatalf("queued state=%+v err=%v, want holder first and pending second", state, err)
	}

	missingDefaultID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(missingDefaultID, repo, group, 1, "queued", false), "t1", "queued", 10, 10, nil); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("default admission without pending cancellation err=%v, want ErrConcurrencyConflict", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, missingDefaultID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial default admission exists err=%v", err)
	}

	thirdID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(thirdID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, nil); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("cancel-in-progress without occupancy mutations err=%v, want ErrConcurrencyConflict", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, thirdID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial cancel-in-progress admission exists err=%v", err)
	}

	mutations := []redisstore.JobSupersedeMutation{
		mutation(firstID, repo, group, false),
		mutation(secondID, repo, group, false),
	}
	if err := entities.CreateJobAdmission(ctx, payload(thirdID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, mutations); err != nil {
		t.Fatalf("atomic cancel-in-progress admission: %v", err)
	}
	for _, id := range []string{firstID, secondID} {
		raw, rev, err := entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatal(err)
		}
		if rev != 2 || !strings.Contains(string(raw), `"state":"cancelled"`) {
			t.Fatalf("occupant %s rev=%d payload=%s, want cancelled revision 2", id, rev, raw)
		}
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != thirdID {
		t.Fatalf("post-cancel state=%+v err=%v, want replacement pending without jumping queue", state, err)
	}

	promoted, err := entities.PromoteJobConcurrency(ctx, 1001, group)
	if err != nil || promoted != thirdID {
		t.Fatalf("promoted=%q err=%v, want replacement %s", promoted, err, thirdID)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != thirdID || len(state.Pending) != 0 {
		t.Fatalf("post-promote state=%+v err=%v, want replacement holder", state, err)
	}

	fourthID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(fourthID, repo, group, 1, "queued", false), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("admission behind promoted holder: %v", err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != thirdID || len(state.Pending) != 1 || state.Pending[0].ID != fourthID {
		t.Fatalf("pre-terminal state=%+v err=%v, want third holder and fourth pending", state, err)
	}
	if rev, err := entities.SaveJobAdmission(ctx, payload(thirdID, repo, group, 2, "succeeded", true), 1, "t1", "queued", "none"); err != nil || rev != 2 {
		t.Fatalf("terminal save rev=%d err=%v", rev, err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != fourthID || len(state.Pending) != 0 {
		t.Fatalf("post-terminal state=%+v err=%v, want pending FIFO occupant promoted", state, err)
	}
}

func TestRedisJobAdmissionWorkflowConcurrencyUnpromotedReplacementCannotBeJumped(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id string, revision int, state string, cancel bool) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"unpromoted replacement order","cancel_in_progress":%t}}}}`, id, revision, state, cancel))
	}
	mutation := func(id string, cancel bool) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, 2, "cancelled", cancel))}
	}

	ctx := context.Background()
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, 1, "queued", true), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, 1, "queued", true), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(firstID, true)}); err != nil {
		t.Fatalf("cancel-in-progress replacement: %v", err)
	}
	nextID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(nextID, 1, "queued", false), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(replacementID, true)}); err != nil {
		t.Fatalf("interleaved replacement: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, "unpromoted replacement order")
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != nextID {
		t.Fatalf("interleaved occupancy=%+v, want newest replacement waiting rather than jumping the queue", state)
	}
	promoted, err := entities.PromoteJobConcurrency(ctx, 1001, "unpromoted replacement order")
	if err != nil || promoted != nextID {
		t.Fatalf("promoted=%q err=%v, want interleaved replacement %s", promoted, err, nextID)
	}
}

func TestRedisJobAdmissionWorkflowConcurrencyExactRepositoryIDIdentity(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newJobID := func() string {
		id, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	payload := func(id, repo string, repositoryID int64, group string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":%d,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, repositoryID, repo, group))
	}

	ctx := context.Background()
	group := "exact repository id identity"
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/old-name", 1001, group), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	renamedID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(renamedID, "GroepOnline/new-name", 1001, group), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("same exact repository id rename admission: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 1 || state.Pending[0].ID != renamedID {
		t.Fatalf("same exact repository id occupancy=%+v err=%v, want rename continuity", state, err)
	}

	contradictoryID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(contradictoryID, "GroepOnline/old-name", 2002, group), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("same repository name with a different exact id admission: %v", err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 1 || state.Pending[0].ID != renamedID {
		t.Fatalf("original exact repository id occupancy changed after contradictory same-name admission: %+v err=%v", state, err)
	}
	contradictoryState, err := entities.LoadJobConcurrencyState(ctx, 2002, group)
	if err != nil || contradictoryState.Holder != contradictoryID || len(contradictoryState.Pending) != 0 {
		t.Fatalf("contradictory exact repository id occupancy=%+v err=%v, want independent holder", contradictoryState, err)
	}
}

func TestRedisWorkflowConcurrencyAdmissionRejectsMissingRepositoryID(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	payload := json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FE1","revision":1,"tenant_id":"t1","state":"queued","impact":{"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"strict admission","cancel_in_progress":false}}}}`)
	err = entities.CreateJobAdmission(context.Background(), payload, "t1", "queued", 10, 10, nil)
	if !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("missing exact repository identity admission err=%v, want ErrBadInput", err)
	}
}

func TestRedisLegacyWorkflowConcurrencyLifecycleReleasesNameKeyedOccupancy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE0"
	repo, group := "GroepOnline/cloudflare", "legacy lifecycle release"
	payload := func(state string, revision int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, jobID, revision, state, repo, group))
	}
	if err := entities.Create(ctx, domain.KindJob, payload("running", 1)); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.SaveJobAdmission(ctx, payload("succeeded", 2), 1, "t1", "active", "none"); err != nil {
		t.Fatalf("legacy lifecycle terminal save: %v", err)
	}
	exists, err := client.HExists(ctx, legacyKey, "holder").Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("legacy name-keyed holder survived terminal lifecycle release")
	}
}

func TestRedisLegacyWorkflowConcurrencyLifecycleReleasesPositiveIdentityNameKeyedOccupancy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE2"
	repo, group := "GroepOnline/cloudflare", "legacy positive identity lifecycle release"
	payload := func(state string, revision int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"repository_id":1001,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, jobID, revision, state, repo, group))
	}
	if err := entities.Create(ctx, domain.KindJob, payload("running", 1)); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := entities.RemoveJobAdmission(ctx, jobID, 1, "t1", "active"); err != nil {
		t.Fatalf("positive-identity legacy delete: %v", err)
	}
	exists, err := client.HExists(ctx, legacyKey, "holder").Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("positive-identity legacy name-keyed holder survived terminal lifecycle release")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationMovesExactIdentityOccupancy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE0"
	repo, group := "GroepOnline/cloudflare", "legacy migration"
	payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, jobID, repo, group))
	if err := entities.Create(ctx, domain.KindJob, payload); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}

	report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("legacy migration: %v", err)
	}
	if report.ScannedJobs != 1 || report.MigratedGroups != 1 || report.MigratedLegacyKeys != 1 {
		t.Fatalf("migration report=%+v, want one job/group/legacy key", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != jobID || len(state.Pending) != 0 {
		t.Fatalf("migrated exact occupancy=%+v err=%v", state, err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 0 {
		t.Fatalf("legacy key still exists after migration: %q", legacyKey)
	}
	for _, key := range []string{"{tenant:ctl-job}:conc-id-migration-complete", "{tenant:ctl-job}:conc-id-activated"} {
		value, err := client.Get(ctx, key).Result()
		if err != nil || value != "1" {
			t.Fatalf("migration marker %s=%q err=%v, want exact activation evidence", key, value, err)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationDoesNotReactivateAfterRollback(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("initial migration: %v", err)
	}
	if err := client.Del(ctx, "{tenant:ctl-job}:conc-id-activated").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("post-rollback migration scan: %v", err)
	}
	value, err := client.Get(ctx, "{tenant:ctl-job}:conc-id-activated").Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("rollback activation marker=%q err=%v, want absent", value, err)
	}
	value, err = client.Get(ctx, "{tenant:ctl-job}:conc-id-migration-complete").Result()
	if err != nil || value != "1" {
		t.Fatalf("completion marker=%q err=%v, want durable migration evidence", value, err)
	}
}

func TestRedisJobAdmissionWorkflowConcurrencyConcurrentAdmission(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	firstID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	secondID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	repo, group := "GroepOnline/cloudflare", "concurrent workflow admission"
	payload := func(id string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, repo, group))
	}

	ctx := context.Background()
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, id := range []string{firstID, secondID} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			errs <- entities.CreateJobAdmission(ctx, payload(id), "t1", "queued", 10, 10, nil)
		}(id)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent admission: %v", err)
		}
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != firstID && state.Holder != secondID {
		t.Fatalf("holder=%q, want one concurrent admission", state.Holder)
	}
	wantPending := firstID
	if state.Holder == firstID {
		wantPending = secondID
	}
	if len(state.Pending) != 1 || state.Pending[0].ID != wantPending {
		t.Fatalf("pending=%+v, want the other concurrent admission %s", state.Pending, wantPending)
	}
}

func TestRedisJobConcurrencyRejectsHolderPendingCorruption(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	clock := jobConcurrencyClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	firstID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	secondID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	repo, group := "GroepOnline/cloudflare", "corrupt holder pending overlap"
	payload := func(id string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, repo, group))
	}
	ctx := context.Background()
	if err := entities.CreateJobAdmission(ctx, payload(firstID), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(secondID), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	key := exactMigrationKey(1001, group)
	corruptPending := fmt.Sprintf(`[{"id":%q,"since_ms":1},{"id":%q,"since_ms":2}]`, firstID, secondID)
	if err := client.HSet(ctx, key, "pending", corruptPending).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.LoadJobConcurrencyState(ctx, 1001, group); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("corrupt load err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := entities.PromoteJobConcurrency(ctx, 1001, group); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("corrupt promote err=%v, want ErrConcurrencyConflict", err)
	}
}
