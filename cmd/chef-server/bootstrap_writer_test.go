package main

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestEffectiveBootstrapRecordsApplyOfflineContract(t *testing.T) {
	validator, err := bootstrap.CompileSchemas(filepath.Join("..", "..", "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	contract := offlineContract{
		HeartbeatIntervalMS: 100,
		AcceptTTLMS:         5000,
		RunningLeaseTTLMS:   4000,
		ReaperIntervalMS:    100,
		FailoverBudgetMS:    100,
		SelfFenceMarginMS:   20,
		NodeJWTMaxTTLSec:    600,
	}
	records, err := loadEffectiveBootstrapRecords(validator, filepath.Join("..", "..", "configs", "bootstrap"), contract)
	if err != nil {
		t.Fatal(err)
	}
	var policy *domain.PlatformPolicy
	for _, record := range records {
		if record.Stem != string(domain.KindPlatformPolicy) {
			continue
		}
		var decoded domain.PlatformPolicy
		if err := json.Unmarshal(record.Raw, &decoded); err != nil {
			t.Fatal(err)
		}
		policy = &decoded
	}
	if policy == nil {
		t.Fatal("effective bootstrap records lack platform policy")
	}
	if policy.HeartbeatIntervalMs != contract.HeartbeatIntervalMS || policy.AcceptTTLMs != contract.AcceptTTLMS || policy.RunningLeaseTTLMs != contract.RunningLeaseTTLMS || policy.ReaperIntervalMs != contract.ReaperIntervalMS || policy.FailoverBudgetMs != contract.FailoverBudgetMS || policy.SelfFenceMarginMs != contract.SelfFenceMarginMS || policy.NodeJWTMaxTTLSec != contract.NodeJWTMaxTTLSec {
		t.Fatalf("effective policy timings=%+v want %+v", policy, contract)
	}
}

func TestEffectiveBootstrapRecordsRejectInvalidOfflineContract(t *testing.T) {
	validator, err := bootstrap.CompileSchemas(filepath.Join("..", "..", "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	contract := offlineContract{
		HeartbeatIntervalMS: 5000,
		AcceptTTLMS:         1,
		RunningLeaseTTLMS:   45000,
		ReaperIntervalMS:    100,
		FailoverBudgetMS:    15000,
		SelfFenceMarginMS:   20,
		NodeJWTMaxTTLSec:    600,
	}
	if _, err := loadEffectiveBootstrapRecords(validator, filepath.Join("..", "..", "configs", "bootstrap"), contract); err == nil {
		t.Fatal("invalid effective offline contract accepted")
	}
}

func TestBootstrapWriteEnabled(t *testing.T) {
	t.Run("flag wins", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "false")
		got, err := bootstrapWriteEnabled(true)
		if err != nil || !got {
			t.Fatalf("got=%v err=%v, want true", got, err)
		}
	})
	t.Run("env true", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "true")
		got, err := bootstrapWriteEnabled(false)
		if err != nil || !got {
			t.Fatalf("got=%v err=%v, want true", got, err)
		}
	})
	t.Run("env false", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "false")
		got, err := bootstrapWriteEnabled(false)
		if err != nil || got {
			t.Fatalf("got=%v err=%v, want false", got, err)
		}
	})
	t.Run("invalid env", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "perhaps")
		if _, err := bootstrapWriteEnabled(false); err == nil {
			t.Fatal("invalid CHEF_BOOTSTRAP_WRITE accepted")
		}
	})
}
