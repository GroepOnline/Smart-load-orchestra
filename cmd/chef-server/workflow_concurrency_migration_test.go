package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestLegacyWorkflowConcurrencyMigrationStateTransitions(t *testing.T) {
	migration := &legacyWorkflowConcurrencyMigration{}
	if err := migration.incompleteErr(); err == nil || !strings.Contains(err.Error(), "migration pending") {
		t.Fatalf("initial incomplete err=%v, want migration pending", err)
	}
	errInjected := errors.New("injected migration failure")
	migration.fail(errInjected)
	if err := migration.incompleteErr(); !errors.Is(err, errInjected) {
		t.Fatalf("failed incomplete err=%v, want injected failure", err)
	}
	report := redisstore.JobConcurrencyMigrationReport{ScannedJobs: 2, OccupancyKeys: 1, MigratedGroups: 1, MigratedLegacyKeys: 1}
	migration.succeed(report)
	if err := migration.incompleteErr(); err != nil {
		t.Fatalf("complete migration err=%v, want nil", err)
	}
	if migration.report != report {
		t.Fatalf("migration report=%+v, want %+v", migration.report, report)
	}
}

func TestLegacyWorkflowConcurrencyMigrationWrapPassesThroughAfterCompletion(t *testing.T) {
	migration := &legacyWorkflowConcurrencyMigration{}
	migration.succeed(redisstore.JobConcurrencyMigrationReport{})
	called := false
	handler := migration.wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil))
	if !called || res.Code != http.StatusNoContent {
		t.Fatalf("wrapped response called=%v status=%d, want pass-through 204", called, res.Code)
	}
}
