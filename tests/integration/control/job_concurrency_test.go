//go:build integration

package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

type jobConcurrencyClock struct{}

func (jobConcurrencyClock) Now() time.Time { return time.Now().UTC() }

func TestRedisJobAdmissionConcurrencyGuard(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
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
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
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

func TestRedisJobAdmissionAtomicSupersede(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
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
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	mutation := func(id string, repo, group string) redisstore.JobSupersedeMutation {
		return redisstore.JobSupersedeMutation{
			ID:       id,
			IfMatch:  1,
			TenantID: "t1",
			Payload:  string(payload(id, repo, group, 2, "cancelled")),
		}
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
}

func TestRedisJobAdmissionAtomicSupersedeMultiple(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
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
