package main

import (
	"encoding/json"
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

func TestLegacyWorkflowConcurrencyMigrationWrapDoesNotLeakInternalError(t *testing.T) {
	migration := &legacyWorkflowConcurrencyMigration{}
	migration.fail(errors.New("valkey dial secret"))
	handler := migration.wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/control/pools?token=secret", nil))
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503", res.Code)
	}
	var body struct {
		Detail   string `json:"detail"`
		Instance string `json:"instance"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Detail != "workflow_concurrency_migration_incomplete" {
		t.Fatalf("detail=%q, want fixed migration boundary detail", body.Detail)
	}
	if body.Instance != "/v1/control/pools" {
		t.Fatalf("instance=%q, want escaped request path", body.Instance)
	}
	if strings.Contains(res.Body.String(), "valkey") || strings.Contains(res.Body.String(), "secret") {
		t.Fatalf("internal migration error leaked in body: %s", res.Body.String())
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

func TestMigrateDeadLetterIndexesWithConfigRequiresPin(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrateDeadLetterIndexesWithConfig(t.Context(), cfg, nil); err == nil {
		t.Fatal("expected error for nil Valkey pin in migrateDeadLetterIndexesWithConfig")
	}
	if err := runTelemetryDeadLetterIndexMigration(t.Context(), []string{"control", "telemetry"}, cfg, nil, nil); err != nil {
		t.Fatalf("expected combined control+telemetry planes to skip DLQ migration, got: %v", err)
	}
	if err := runTelemetryDeadLetterIndexMigration(t.Context(), []string{"telemetry"}, cfg, nil, nil); err == nil {
		t.Fatal("expected telemetry-only plane to invoke DLQ migration and fail on nil pin")
	}
}
