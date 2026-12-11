//go:build integration

package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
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
	if err := entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatal(err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "groepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, 0); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("same normalized group err=%v, want ErrConcurrencyConflict", err)
	}
	if rev, err := entities.SaveJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 2, "succeeded"), 1, "t1", "queued", "none"); err != nil || rev != 2 {
		t.Fatalf("terminal SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatalf("create after terminal release: %v", err)
	}

	journalID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_integration"}`)
	if rev, err := entities.SaveJobAdmissionWithJournal(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 2, "succeeded"), 1, "t1", "queued", "none", "mut_job_concurrency_integration", journal, time.Minute, ""); err != nil || rev != 2 {
		t.Fatalf("journal terminal save rev=%d err=%v", rev, err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "JOURNAL-GROUP", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatalf("create after journal terminal release: %v", err)
	}

	removeID := newJobID()
	if err := entities.CreateJobAdmission(ctx, payload(removeID, "GroepOnline/cloudflare", "remove-group", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatal(err)
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_remove"}`)
	if err := entities.RemoveJobAdmissionWithJournal(ctx, removeID, 1, "t1", "queued", "mut_job_concurrency_remove", removeJournal, time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if err := entities.CreateJobAdmission(ctx, payload(newJobID(), "GroepOnline/cloudflare", "REMOVE-GROUP", 1, "queued"), "t1", "queued", 10, 10, 0); err != nil {
		t.Fatalf("create after journal delete release: %v", err)
	}
}
