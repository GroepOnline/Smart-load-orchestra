//go:build integration

package control

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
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

func TestRedisJobAdmissionAtomicSupersedeReleasesPositiveIdentityLegacyOccupancy(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy positive identity supersede"
	legacyID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE3"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE4"
	payload := func(id, state string, revision int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"repository_id":1001,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	if err := entities.Create(ctx, domain.KindJob, payload(legacyID, "queued", 1)); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(ctx, legacyKey, "holder", legacyID).Err(); err != nil {
		t.Fatal(err)
	}
	mutation := redisstore.JobSupersedeMutation{ID: legacyID, IfMatch: 1, TenantID: "t1", Payload: string(payload(legacyID, "cancelled", 2))}
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "queued", 1), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation}); err != nil {
		t.Fatalf("atomic supersede with positive-identity legacy release: %v", err)
	}
	exists, err := client.HExists(ctx, legacyKey, "holder").Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("positive-identity legacy name-keyed holder survived atomic supersede")
	}
}

func TestRedisJobAdmissionAtomicSupersede(t *testing.T) {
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
	payloadWithRepositoryID := func(id, repo string, repositoryID int64, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":%d,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repositoryID, repo, group))
	}
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return payloadWithRepositoryID(id, repo, 1001, group, revision, state)
	}
	mutationWithRepositoryID := func(id string, repo string, repositoryID int64, group string) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{
			ID:       id,
			IfMatch:  1,
			TenantID: "t1",
			Payload:  string(payloadWithRepositoryID(id, repo, repositoryID, group, 2, "cancelled")),
		}
	}
	mutation := func(id string, repo, group string) redisstore.JobSupersedeMutation {
		return mutationWithRepositoryID(id, repo, 1001, group)
	}

	ctx := context.Background()
	firstID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "atomic-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", "atomic-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(firstID, "GroepOnline/cloudflare", "atomic-group")}); err != nil {
		t.Fatalf("atomic supersede with concurrency release: %v", err)
	}
	oldRaw, oldRev, err := entities.Load(ctx, domain.KindJob, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if oldRev != 2 || !json.Valid(oldRaw) || !strings.Contains(string(oldRaw), `"state":"cancelled"`) {
		t.Fatalf("superseded rev=%d payload=%s", oldRev, oldRaw)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, replacementID); err != nil {
		t.Fatalf("replacement missing after atomic admission: %v", err)
	}
	queuedCount, err := client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "1" {
		t.Fatalf("queued count=%q err=%v, want exactly one replacement", queuedCount, err)
	}
	memberClass, err := client.HGet(ctx, redisstore.JobAdmissionMembersKey(), `"t1":`+firstID).Result()
	if err != redis.Nil || memberClass != "" {
		t.Fatalf("superseded member class=%q err=%v, want released", memberClass, err)
	}
	memberClass, err = client.HGet(ctx, redisstore.JobAdmissionMembersKey(), `"t1":`+replacementID).Result()
	if err != nil || memberClass != "queued" {
		t.Fatalf("replacement member class=%q err=%v, want queued", memberClass, err)
	}

	staleID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(staleID, "GroepOnline/cloudflare", "stale-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	staleMutation := mutation(staleID, "GroepOnline/cloudflare", "stale-group")
	staleMutation.IfMatch = 99
	rejectedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(rejectedReplacementID, "GroepOnline/cloudflare", "stale-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{staleMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("stale supersede err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, rejectedReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after stale supersede err=%v", err)
	}
	staleRaw, staleRev, err := entities.Load(ctx, domain.KindJob, staleID)
	if err != nil {
		t.Fatal(err)
	}
	if staleRev != 1 || !strings.Contains(string(staleRaw), `"state":"queued"`) {
		t.Fatalf("stale candidate mutated rev=%d payload=%s", staleRev, staleRaw)
	}
	queuedCount, err = client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "2" {
		t.Fatalf("queued count after rejected supersede=%q err=%v, want unchanged two live admissions", queuedCount, err)
	}

	mutatedIdentityID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedIdentityID, "GroepOnline/cloudflare", "identity-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutatedIdentityMutation := mutation(mutatedIdentityID, "GroepOnline/cloudflare", "other-group")
	mutatedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedReplacementID, "GroepOnline/cloudflare", "identity-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutatedIdentityMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated concurrency identity err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, mutatedReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after identity mismatch err=%v", err)
	}

	mutatedRepositoryIdentityID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedRepositoryIdentityID, "GroepOnline/cloudflare", "repository-identity-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutatedRepositoryIdentityMutation := mutationWithRepositoryID(mutatedRepositoryIdentityID, "GroepOnline/cloudflare", 2002, "repository-identity-group")
	mutatedRepositoryReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(mutatedRepositoryReplacementID, "GroepOnline/cloudflare", "repository-identity-group", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutatedRepositoryIdentityMutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated repository identity err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, mutatedRepositoryReplacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after repository identity mismatch err=%v", err)
	}
}

func TestRedisJobAdmissionAtomicSupersedeRejectsRepositoryMutationWithoutConcurrency(t *testing.T) {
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
	payload := func(id, repo string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q}}`, id, revision, state, repo))
	}

	ctx := context.Background()
	unchangedID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(unchangedID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	unchangedMutation := redisstore.JobSupersedeMutation{
		ID:       unchangedID,
		IfMatch:  1,
		TenantID: "t1",
		Payload:  string(payload(unchangedID, "GroepOnline/cloudflare", 2, "cancelled")),
	}
	unchangedReplacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(unchangedReplacementID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{unchangedMutation}); err != nil {
		t.Fatalf("unchanged repository without concurrency: %v", err)
	}

	oldID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(oldID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	mutation := redisstore.JobSupersedeMutation{
		ID:       oldID,
		IfMatch:  1,
		TenantID: "t1",
		Payload:  string(payload(oldID, "GroepOnline/other-repository", 2, "cancelled")),
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation}); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("mutated repository without concurrency err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := entities.Load(ctx, domain.KindJob, replacementID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("partial replacement exists after repository mutation err=%v", err)
	}
}

func TestRedisJobAdmissionAtomicSupersedeMultiple(t *testing.T) {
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
	payload := func(id string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q}`, id, revision, state))
	}
	mutation := func(id string) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, 2, "cancelled"))}
	}

	ctx := context.Background()
	firstID, secondID := newJobID(), newJobID()
	for _, id := range []string{firstID, secondID} {
		if err := entities.CreateJobAdmission(ctx, payload(id, 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
			t.Fatal(err)
		}
	}
	replacementID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(replacementID, 1, "queued"), "t1", "queued", 10, 10, []redisstore.JobSupersedeMutation{mutation(firstID), mutation(secondID)}); err != nil {
		t.Fatalf("multiple atomic supersede: %v", err)
	}
	for _, id := range []string{firstID, secondID} {
		raw, rev, err := entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatal(err)
		}
		if rev != 2 || !strings.Contains(string(raw), `"state":"cancelled"`) {
			t.Fatalf("superseded %s rev=%d payload=%s", id, rev, raw)
		}
	}
	queuedCount, err := client.HGet(ctx, redisstore.JobAdmissionCountersKey(), `"t1":queued`).Result()
	if err != nil || queuedCount != "1" {
		t.Fatalf("queued count after multiple supersede=%q err=%v, want exactly one replacement", queuedCount, err)
	}
}

func seedJobConcurrencyRuntimeEntities(t *testing.T, valkeyAddr string) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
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
	newID := func(kind domain.EntityKind) string {
		id, err := ids.NewEntityID(kind)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	poolID, systemID, profileID, sourceID = newID(domain.KindPool), newID(domain.KindSystem), newID(domain.KindExecutionProfile), newID(domain.KindSource)
	adapterID, rateCardID, secretID := newID(domain.KindAdapterType), newID(domain.KindRateCard), newID(domain.KindSecretRef)
	now := clock.Now()
	env := func(id string) domain.Envelope {
		return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	}
	disk := int64(1 << 30)
	docs := []struct {
		kind domain.EntityKind
		v    any
	}{
		{domain.KindPlatformPolicy, domain.PlatformPolicy{
			Envelope: env(newID(domain.KindPlatformPolicy)), HeartbeatIntervalMs: 100, AcceptTTLMs: 5000,
			RunningLeaseTTLMs: 1000, ReaperIntervalMs: 100, FailoverBudgetMs: 100, SelfFenceMarginMs: 20,
			OfflineLogBufferBytes: 65536, NodeJWTMaxTTLSec: 600, RunnerImageMaxAgeDays: 63,
			Limits: []domain.Limit{{Name: "node_response_body", Value: 65536, Unit: "bytes"}}, ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
			DispatchMode: domain.DispatchLive, DedupePolicy: domain.DedupeNone,
		}},
		{domain.KindAdapterType, domain.AdapterType{Envelope: env(adapterID), Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}}},
		{domain.KindRateCard, domain.RateCard{Envelope: env(rateCardID), Unit: domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now}},
		{domain.KindSecretRef, domain.SecretRef{Envelope: env(secretID), Provider: domain.SecretEnv, ExternalURI: "env://S", RotationVersion: 1, AllowedBindings: []string{"src"}}},
		{domain.KindPool, domain.Pool{Envelope: env(poolID), Name: "workflow-concurrency-integration", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}},
		{domain.KindExecutionProfile, domain.ExecutionProfile{
			Envelope: env(profileID), PreferredIsolationOrder: []string{"moby-rootless"},
			SpecsByIsolation: map[string]map[string]any{"moby-rootless": {}}, DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20, DiskBytes: &disk},
			TimeoutSec: 60, CachePolicy: "none", AllowedSecretRefs: []string{},
		}},
		{domain.KindSystem, domain.System{
			Envelope: env(systemID), AdapterTypeID: adapterID, PoolID: poolID, Tier: 1,
			Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20, DiskBytes: &disk},
			SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities: []string{"linux"}, Labels: []string{"m4"}, TrustPolicy: "trusted", RateCardRef: &rateCardID, MaxConcurrency: 4, Status: domain.SystemOnline,
		}},
		{domain.KindRule, domain.Rule{
			Envelope: env(newID(domain.KindRule)), When: map[string]any{}, Then: map[string]any{}, PoolID: poolID, ApplyProfile: profileID,
			AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1, "load": 1, "pressure": 1, "latency": 1, "health": 1, "cost": 1},
			PsiThresholds: map[string]float64{"cpu_avg10_micro_pct": 0, "memory_avg10_micro_pct": 0, "io_avg10_micro_pct": 0, "max_age_ms": 0}, TierHysteresis: 0, Preemption: false,
		}},
		{domain.KindSource, domain.Source{Envelope: env(sourceID), TrustTier: "trusted", SecretRef: secretID, CronPriorityCap: 100, LabelMapping: map[string]string{}}},
		{domain.KindTenantQuota, domain.TenantQuota{Envelope: env(newID(domain.KindTenantQuota)), TenantID: "m4-integration", MaxConcurrentJobs: 4, MaxQueuedJobs: 4, MaxBurstSpendUSD24h: 0, MaxAPIRPS: 100, MaxActiveWSStreams: 4}},
	}
	for _, doc := range docs {
		raw, err := json.Marshal(doc.v)
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(context.Background(), doc.kind, raw); err != nil {
			t.Fatalf("seed %s: %v", doc.kind, err)
		}
	}
	sysRaw, _, err := entities.Load(context.Background(), domain.KindSystem, systemID)
	if err != nil {
		t.Fatal(err)
	}
	var system domain.System
	if err := json.Unmarshal(sysRaw, &system); err != nil {
		t.Fatal(err)
	}
	if err := entities.SyncPoolSystem(context.Background(), system, system.Revision); err != nil {
		t.Fatalf("project system: %v", err)
	}
	return poolID, systemID, profileID, sourceID
}

func workflowConcurrencyJobPayload(t *testing.T, poolID, sourceID, profileID, key, group string, cancelInProgress bool) string {
	t.Helper()
	now := time.Now().UTC()
	sha := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	job := domain.Job{
		TenantID: "m4-integration", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: key,
		Impact: &domain.JobImpact{
			WorkloadID: "workflow-concurrency:test", WorkloadVersion: "1", Repo: "GroepOnline/cloudflare", RepositoryID: 1001,
			HeadSHA: sha, TreeSHA: sha, Command: "npm test", LockfileDigest: digest,
			Platform: "linux/amd64", PolicyDigest: digest, ScanFreshnessSec: 300, ScannedAt: now,
			DependencyClosure: []domain.ImpactDependency{{Name: "node", Digest: digest}},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType: "push", Ref: "refs/heads/main", WorkflowPath: ".github/workflows/ci.yml", WorkflowJobID: "test",
				WorkflowBlobSHA: sha, TriggerEvents: []string{"push"}, ExecutionSemantics: "EXACT_SOURCE_EVENT",
				SelectorState: "STATIC", Selectors: []domain.ImpactWorkflowSelector{{Labels: []string{"m4"}}}, TargetUntrustedEphemeral: true,
				Concurrency:  &domain.ImpactWorkflowConcurrency{Group: group, CancelInProgress: cancelInProgress},
				Capabilities: &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes: []string{}, ClassificationMode: domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion, ClassificationObservedAt: now,
			},
		},
	}
	admission := map[string]any{
		"tenant_id": job.TenantID, "pool_id": job.PoolID, "source_id": job.SourceID, "profile_id": job.ProfileID,
		"priority": job.Priority, "trust_tier": job.TrustTier, "handoff_mode": job.HandoffMode,
		"estimated_units": job.EstimatedUnits, "idempotency_key": job.IdempotencyKey, "impact": job.Impact,
	}
	raw, err := json.Marshal(admission)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestControlWorkflowConcurrencyEndToEnd(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	poolID, _, profileID, sourceID := seedJobConcurrencyRuntimeEntities(t, valkeyAddr)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	operator := controlToken(t, key, jwks.URL, "control:read control:write")
	group := "end-to-end workflow concurrency"
	createJob := func(name string, cancel bool) string {
		t.Helper()
		payload := workflowConcurrencyJobPayload(t, poolID, sourceID, profileID, "job-"+name, group, cancel)
		status, body, _ := request(t, http.MethodPost, base+"/v1/control/jobs", operator, payload, http.Header{"Idempotency-Key": {"create-" + name}})
		if status != http.StatusCreated {
			t.Fatalf("create %s status=%d body=%s", name, status, body)
		}
		var created struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(body, &created); err != nil || created.ID == "" {
			t.Fatalf("decode %s err=%v body=%s", name, err, body)
		}
		return created.ID
	}

	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	// A fresh environment has no pre-identity occupancy, so the exact-id
	// cutover is drained by definition.
	activateJobConcurrencyIdentityCutover(t, client)
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	firstID := createJob("first", false)
	firstAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", firstID)
	if _, _, err := entities.Load(ctx, domain.KindAttempt, firstAttemptID); err != nil {
		t.Fatalf("first holder did not dispatch exact attempt: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 0 {
		t.Fatalf("first occupancy=%+v err=%v", state, err)
	}

	secondID := createJob("second", false)
	secondAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", secondID)
	if _, _, err := entities.Load(ctx, domain.KindAttempt, secondAttemptID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("pending second attempt err=%v, want not found", err)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != firstID || len(state.Pending) != 1 || state.Pending[0].ID != secondID {
		t.Fatalf("second occupancy=%+v err=%v", state, err)
	}

	thirdID := createJob("third", true)
	for _, id := range []string{firstID, secondID} {
		raw, _, err := entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatal(err)
		}
		var job struct {
			State string `json:"state"`
		}
		if err := json.Unmarshal(raw, &job); err != nil {
			t.Fatal(err)
		}
		if job.State != string(domain.JobCancelled) {
			t.Fatalf("occupant %s state=%q, want cancelled", id, job.State)
		}
	}
	thirdAttemptID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", thirdID)
	deadline := time.Now().Add(12 * time.Second)
	for {
		_, _, err := entities.Load(ctx, domain.KindAttempt, thirdAttemptID)
		if err == nil {
			break
		}
		if !errors.Is(err, redisstore.ErrNotFound) {
			t.Fatalf("third attempt load: %v", err)
		}
		if time.Now().After(deadline) {
			state, stateErr := entities.LoadJobConcurrencyState(ctx, 1001, group)
			t.Fatalf("replacement was not promoted and dispatched; state=%+v stateErr=%v attemptErr=%v", state, stateErr, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	state, err = entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != thirdID || len(state.Pending) != 0 {
		t.Fatalf("post-reconcile occupancy=%+v err=%v, want replacement holder", state, err)
	}
}

// activateJobConcurrencyIdentityCutover marks the drained exact-repository-id
// occupancy cutover. Dispatch stays closed until the marker exists, so an
// environment without pre-identity occupancy has to activate it explicitly.
func activateJobConcurrencyIdentityCutover(t *testing.T, client *redis.Client) {
	t.Helper()
	if err := client.Set(context.Background(), "{tenant:ctl-job}:conc-id-activated", "1", 0).Err(); err != nil {
		t.Fatalf("activate workflow concurrency identity cutover: %v", err)
	}
}

func migrationJobPayload(id string, repositoryID int64, repo, group, state string) json.RawMessage {
	if repositoryID > 0 {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":%q,"impact":{"repository_id":%d,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, state, repositoryID, repo, group))
	}
	return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, state, repo, group))
}

func legacyMigrationKey(repo, group string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	return "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", sum[:])
}

func exactMigrationKey(repositoryID int64, group string) string {
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)))
	return "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", sum[:])
}

func migrationEntityStore(t *testing.T) (*redisstore.EntityStore, *redis.Client) {
	t.Helper()
	migrationStoreMu.Lock()
	t.Cleanup(migrationStoreMu.Unlock)
	valkeyAddr := sharedMigrationValkeyEndpoint(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	t.Cleanup(func() { _ = client.Close() })
	if err := client.FlushAll(context.Background()).Err(); err != nil {
		t.Fatalf("reset shared migration valkey: %v", err)
	}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	return entities, client
}

func TestRedisLegacyWorkflowConcurrencyMigrationMergesRenameOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy rename merge"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE2"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, "GroepOnline/old-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, "GroepOnline/new-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", holderID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":200}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}

	report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("rename migration: %v", err)
	}
	if report.MigratedGroups != 1 || report.MigratedLegacyKeys != 2 {
		t.Fatalf("migration report=%+v, want one group/two legacy keys", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != holderID || len(state.Pending) != 1 || state.Pending[0].ID != pendingID {
		t.Fatalf("merged exact occupancy=%+v, want holder %s pending %s", state, holderID, pendingID)
	}
	for _, key := range []string{oldKey, newKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 0 {
			t.Fatalf("legacy key %q still exists", key)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsPreIdentityActiveJob(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy pre identity"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE3"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 0, "GroepOnline/cloudflare", group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey("GroepOnline/cloudflare", group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("pre-identity migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("ambiguous pre-identity legacy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsContradictoryExactIDs(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy contradictory ids"
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE4"
	secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE5"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(firstID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(secondID, 2002, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", firstID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("contradictory migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("contradictory legacy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationValidatesExactOnlyOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only validation"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEE"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEF"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("exact-only migration validation: %v", err)
	}
	if report.MigratedGroups != 0 || report.MigratedLegacyKeys != 0 || report.OccupancyKeys != 1 {
		t.Fatalf("exact-only report=%+v, want validation without migration counts", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != holderID || len(state.Pending) != 1 || state.Pending[0].ID != pendingID {
		t.Fatalf("exact-only occupancy=%+v, want holder %s pending %s", state, holderID, pendingID)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationPreservesExactPendingOrderForEqualTimestamps(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only equal pending order"
	ids := make([]string, 0, 12)
	pendingJSON := strings.Builder{}
	pendingJSON.WriteByte('[')
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("job_01ARZ3NDEKTSV4RRFFQ69G50%02d", i)
		ids = append(ids, id)
		if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(id, 1001, repo, group, "queued")); err != nil {
			t.Fatal(err)
		}
		if i != 0 {
			pendingJSON.WriteByte(',')
		}
		_, _ = fmt.Fprintf(&pendingJSON, `{"id":%q,"since_ms":100}`, id)
	}
	pendingJSON.WriteByte(']')
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "pending", pendingJSON.String()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("exact-only migration validation: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != len(ids) {
		t.Fatalf("exact-only pending len=%d, want %d", len(state.Pending), len(ids))
	}
	for i, id := range ids {
		if state.Pending[i].ID != id {
			t.Fatalf("exact-only pending order at %d=%s, want %s; full=%+v", i, state.Pending[i].ID, id, state.Pending)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsWrongExactOnlyOccupant(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only wrong occupant"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF1"
	wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF2"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(wrongID, 2002, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID)).Err(); err != nil {
		t.Fatal(err)
	}
	before, err := client.HGetAll(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("wrong exact-only occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	after, err := client.HGetAll(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("exact-only occupancy mutated on conflict: before=%v after=%v", before, after)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsExactLegacySplitOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy split occupancy"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE6"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE7"
	if err := entities.CreateJobAdmission(ctx, migrationJobPayload(holderID, 1001, repo, group, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":300}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	before, err := client.HGetAll(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("split occupancy migration err=%v, want ErrConcurrencyConflict", err)
	}
	after, err := client.HGetAll(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("legacy key mutated on conflict: before=%v after=%v", before, after)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != holderID || len(state.Pending) != 0 {
		t.Fatalf("exact occupancy mutated on conflict: %+v err=%v", state, err)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsUnknownKeyBeforePartialMigration(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy unknown key isolation"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE8"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	unknownKey := legacyMigrationKey("GroepOnline/unowned", group)
	if err := client.HSet(ctx, unknownKey, "holder", "job_01ARZ3NDEKTSV4RRFFQ69G5FE9").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("unknown-key migration err=%v, want ErrConcurrencyConflict", err)
	}
	for _, key := range []string{legacyKey, unknownKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 1 {
			t.Fatalf("key %q mutated despite pre-migration ambiguity", key)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationSortsMergedPendingByObservedTime(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy rename ordering"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEA"
	oldPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEB"
	newEarlyPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEC"
	newLatePendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FED"
	for id, repo := range map[string]string{
		holderID:          "GroepOnline/old-name",
		oldPendingID:      "GroepOnline/old-name",
		newEarlyPendingID: "GroepOnline/new-name",
		newLatePendingID:  "GroepOnline/new-name",
	} {
		if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(id, 1001, repo, group, "queued")); err != nil {
			t.Fatal(err)
		}
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":200}]`, oldPendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100},{"id":%q,"since_ms":300}]`, newEarlyPendingID, newLatePendingID)).Err(); err != nil {
		t.Fatal(err)
	}

	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("ordered migration: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{state.Pending[0].ID, state.Pending[1].ID, state.Pending[2].ID}
	want := []string{newEarlyPendingID, oldPendingID, newLatePendingID}
	if state.Holder != holderID || len(state.Pending) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("merged occupancy=%+v, want holder %s pending %v", state, holderID, want)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsDuplicateHoldersAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy duplicate holders"
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEE"
	secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEF"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(firstID, 1001, "GroepOnline/old-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(secondID, 1001, "GroepOnline/new-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", firstID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "holder", secondID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("duplicate-holder migration err=%v, want ErrConcurrencyConflict", err)
	}
	for _, key := range []string{oldKey, newKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 1 {
			t.Fatalf("legacy key %q mutated despite duplicate holders", key)
		}
	}
	exactKey := exactMigrationKey(1001, group)
	exists, err := client.Exists(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 0 {
		t.Fatal("exact key was created despite duplicate-holder conflict")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsInvalidJobState(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy invalid state"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF0"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "bogus-terminal-ish")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("invalid-state migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite invalid job state")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsUnknownPendingFieldsAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy unknown pending fields"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF1"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	rawPending := fmt.Sprintf(`[{"id":%q,"since_ms":100,"unexpected":"evidence"}]`, jobID)
	if err := client.HSet(ctx, legacyKey, "pending", rawPending).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("unknown-pending-field migration err=%v, want ErrConcurrencyConflict", err)
	}
	got, err := client.HGet(ctx, legacyKey, "pending").Result()
	if err != nil {
		t.Fatal(err)
	}
	if got != rawPending {
		t.Fatalf("legacy pending mutated: got %q want %q", got, rawPending)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsNoopOccupancyKey(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	noopKey := "{tenant:ctl-job}:conc:none"
	if err := client.HSet(ctx, noopKey, "holder", "job_01ARZ3NDEKTSV4RRFFQ69G5FF2").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("noop occupancy migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, noopKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("noop occupancy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsMissingOccupantEntityAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy missing occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF3"
	missingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF4"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", missingID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("missing-occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite missing occupant entity")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsTerminalOccupantAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy terminal occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF5"
	terminalID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF6"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(terminalID, 1001, repo, group, "succeeded")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, terminalID)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("terminal-occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite terminal occupant")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsWrongIdentityOccupantAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy wrong identity occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF7"
	wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF8"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(wrongID, 1001, "GroepOnline/other-repository", group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("wrong-identity migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite wrong-identity occupant")
	}
}
