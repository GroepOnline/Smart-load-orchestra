package domain

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func env(prefix string) Envelope {
	return Envelope{
		ID:            prefix + "_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion: SchemaV1,
		Revision:      1,
		CreatedAt:     t0,
		UpdatedAt:     t0,
	}
}

func ptr[T any](v T) *T { return &v }

func validPolicy() *PlatformPolicy {
	return &PlatformPolicy{
		Envelope:              env("pol"),
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OfflineLogBufferBytes: 1048576,
		NodeJWTMaxTTLSec:      600,
		RunnerImageMaxAgeDays: 63,
		Limits:                []Limit{{Name: "burst_body", Value: 104857600, Unit: "bytes"}},
		ControlEndpoints:      []string{},
		DispatchMode:          DispatchShadow,
		DedupePolicy:          DedupeNone,
	}
}

func validSystem() *System {
	return &System{
		Envelope:           env("sys"),
		AdapterTypeID:      "adt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		PoolID:             "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Tier:               1,
		Resources:          Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		SupportedIsolation: []string{},
		HandoffModes:       []HandoffMode{},
		Capabilities:       []string{},
		Labels:             []string{},
		TrustPolicy:        "private",
		MaxConcurrency:     1,
		Status:             SystemOnline,
	}
}

func validAttempt() *Attempt {
	return &Attempt{
		Envelope:         env("att"),
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SystemID:         "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken:       1,
		LeaseExpiresAtMs: 99999,
		HandoffMode:      HandoffExternalCI,
		IsolationClass:   "rootless",
		EstimatedUnits:   5,
		State:            AttemptOffered,
	}
}

type validator interface{ Validate() error }

func TestEntityValidation(t *testing.T) {
	cases := []struct {
		name  string
		build func() validator
		ok    bool
	}{
		// PlatformPolicy
		{"policy valid", func() validator { return validPolicy() }, true},
		{"policy timers invariant", func() validator {
			p := validPolicy()
			p.AcceptTTLMs = 19999
			return p
		}, false},
		{"policy lease invariant", func() validator {
			p := validPolicy()
			p.RunningLeaseTTLMs = 29999
			return p
		}, false},
		{"policy bad dispatch", func() validator {
			p := validPolicy()
			p.DispatchMode = "bogus"
			return p
		}, false},
		{"policy nil limits", func() validator {
			p := validPolicy()
			p.Limits = nil
			return p
		}, false},
		{"policy limit sync proposal", func() validator {
			p := validPolicy()
			p.Limits[0].SyncProposal = &LimitSyncProposal{
				CurrentLimit: 1, ProposedLimit: 2,
				Source: "https://x.example/feed", ObservedAt: t0,
			}
			return p
		}, true},
		{"policy bad proposal source", func() validator {
			p := validPolicy()
			p.Limits[0].SyncProposal = &LimitSyncProposal{Source: "not a uri"}
			return p
		}, false},
		{"policy bad endpoint", func() validator {
			p := validPolicy()
			p.ControlEndpoints = []string{"no-scheme"}
			return p
		}, false},
		// AdapterType
		{"adapter valid", func() validator {
			return &AdapterType{Envelope: env("adt"), Name: AdapterNodeDaemon, ConfigSchema: map[string]any{}}
		}, true},
		{"adapter bad name", func() validator {
			return &AdapterType{Envelope: env("adt"), Name: "nope", ConfigSchema: map[string]any{}}
		}, false},
		{"adapter nil config", func() validator {
			return &AdapterType{Envelope: env("adt"), Name: AdapterHTTPBurst}
		}, false},
		// Pool
		{"pool valid", func() validator {
			return &Pool{Envelope: env("polp"), Name: "ci", Tiers: []PoolTier{{Tier: 1, Placement: PlacementSpread}}}
		}, true},
		{"pool bad placement", func() validator {
			return &Pool{Envelope: env("polp"), Name: "ci", Tiers: []PoolTier{{Tier: 1, Placement: "squash"}}}
		}, false},
		{"pool tier zero", func() validator {
			return &Pool{Envelope: env("polp"), Name: "ci", Tiers: []PoolTier{{Tier: 0, Placement: PlacementBinpack}}}
		}, false},
		// System
		{"system valid", func() validator { return validSystem() }, true},
		{"system full optional", func() validator {
			s := validSystem()
			s.RateCardRef = ptr("prc_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			s.BudgetRef = ptr("bud_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			s.SecretRef = ptr("sec_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			s.LeaseTTLOverrideMs = ptr(int64(30000))
			s.MaxBurstStartsPerMinute = ptr(int64(10))
			s.BurstHoldSec = ptr(int64(5))
			s.BurstCooldownSec = ptr(int64(5))
			return s
		}, true},
		{"system bad status", func() validator {
			s := validSystem()
			s.Status = "active"
			return s
		}, false},
		{"system bad adapter ref", func() validator {
			s := validSystem()
			s.AdapterTypeID = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			return s
		}, false},
		{"system bad handoff", func() validator {
			s := validSystem()
			s.HandoffModes = []HandoffMode{"bogus"}
			return s
		}, false},
		{"system bad resource", func() validator {
			s := validSystem()
			s.Resources.CPUMillis = 0
			return s
		}, false},
		{"system bad ratecard", func() validator {
			s := validSystem()
			s.RateCardRef = ptr("bud_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			return s
		}, false},
		{"system nil capabilities", func() validator {
			s := validSystem()
			s.Capabilities = nil
			return s
		}, false},
		{"system bad override", func() validator {
			s := validSystem()
			s.LeaseTTLOverrideMs = ptr(int64(0))
			return s
		}, false},
		{"system bad burst", func() validator {
			s := validSystem()
			s.BurstHoldSec = ptr(int64(-1))
			return s
		}, false},
		// Registration
		{"registration valid", func() validator {
			return &Registration{
				Envelope: env("reg"), Status: RegistrationPending,
				Resources: Resources{CPUMillis: 1000, MemoryBytes: 1}, Capabilities: []string{},
			}
		}, true},
		{"registration system link", func() validator {
			r := &Registration{
				Envelope: env("reg"), OwnerSubject: "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", Status: RegistrationApproved,
				Resources: Resources{CPUMillis: 1000, MemoryBytes: 1}, Capabilities: []string{},
				SystemID: ptr("sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
			return r
		}, true},
		{"registration bad system", func() validator {
			r := &Registration{
				Envelope: env("reg"), Status: RegistrationPending,
				Resources: Resources{CPUMillis: 1000, MemoryBytes: 1}, Capabilities: []string{},
				SystemID: ptr("att_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
			return r
		}, false},
		// ExecutionProfile
		{"profile valid", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{"rootless"},
				SpecsByIsolation: map[string]map[string]any{"rootless": {}},
				DefaultResources: Resources{CPUMillis: 1000, MemoryBytes: 1},
				TimeoutSec:       300, CachePolicy: "strict",
				AllowedSecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
			}
		}, true},
		{"profile nil specs", func() validator {
			p := &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				DefaultResources: Resources{CPUMillis: 1, MemoryBytes: 1},
				TimeoutSec:       1, CachePolicy: "x", AllowedSecretRefs: []string{},
			}
			return p
		}, false},
		{"profile bad secret ref", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				SpecsByIsolation: map[string]map[string]any{},
				DefaultResources: Resources{CPUMillis: 1, MemoryBytes: 1},
				TimeoutSec:       1, CachePolicy: "x",
				AllowedSecretRefs: []string{"job_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
			}
		}, false},
		// CacheStore
		{"cache valid", func() validator {
			return &CacheStore{
				Envelope: env("csh"), Endpoint: "https://cache.example", Bucket: "b",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", PresignTTLSec: 60, PartSizeBytes: 1 << 20,
				NamespacePolicy: NamespacePolicy{Trusted: "t", Untrusted: "u"},
			}
		}, true},
		{"cache bad endpoint", func() validator {
			c := &CacheStore{
				Envelope: env("csh"), Endpoint: "cache", Bucket: "b",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", PresignTTLSec: 60, PartSizeBytes: 1,
				NamespacePolicy: NamespacePolicy{Trusted: "t", Untrusted: "u"},
			}
			return c
		}, false},
		// SecretRef
		{"secret valid", func() validator {
			return &SecretRef{
				Envelope: env("sec"), Provider: SecretVault, ExternalURI: "vault://x",
				RotationVersion: 1, AllowedBindings: []string{},
			}
		}, true},
		{"secret bad provider", func() validator {
			return &SecretRef{
				Envelope: env("sec"), Provider: "raw", ExternalURI: "x",
				RotationVersion: 1, AllowedBindings: []string{},
			}
		}, false},
		// Source
		{"source valid", func() validator {
			return &Source{
				Envelope: env("src"), TrustTier: "trusted",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", LabelMapping: map[string]string{},
			}
		}, true},
		{"source nil mapping", func() validator {
			return &Source{
				Envelope: env("src"), TrustTier: "t",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			}
		}, false},
		// Rule
		{"rule valid", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{"fit": 0.5},
				PsiThresholds: map[string]float64{}, TierHysteresis: 0.1,
				BurstBudgetRef: ptr("bud_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
		}, true},
		{"rule null budget", func() validator {
			r := &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
			}
			return r
		}, true},
		{"rule nil when", func() validator {
			return &Rule{
				Envelope: env("rul"), Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
			}
		}, false},
		{"rule negative weight", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{"x": -1},
				PsiThresholds: map[string]float64{},
			}
		}, false},
		// Job
		{"job valid", func() validator {
			return &Job{
				Envelope: env("job"), TenantID: "t1", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Priority: -5, TrustTier: "trusted", HandoffMode: HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "k", State: JobQueued,
			}
		}, true},
		{"job optional refs", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", HandoffMode: HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "k", State: JobRunning,
				BudgetID:          ptr("bud_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
				ResourcesOverride: &Resources{CPUMillis: 1, MemoryBytes: 1},
			}
			return j
		}, true},
		{"job bad state", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: "waiting",
			}
			return j
		}, false},
		{"job bad budget", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
				BudgetID: ptr("job_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
			return j
		}, false},
		// Attempt
		{"attempt valid", func() validator { return validAttempt() }, true},
		{"attempt measured", func() validator {
			a := validAttempt()
			a.MeasuredUsage = ptr(int64(3))
			return a
		}, true},
		{"attempt terminal duration", func() validator {
			a := validAttempt()
			a.State = AttemptSucceeded
			a.MeasuredDurationMS = ptr(int64(3123))
			return a
		}, true},
		{"attempt duration before terminal", func() validator {
			a := validAttempt()
			a.MeasuredDurationMS = ptr(int64(3123))
			return a
		}, false},
		{"attempt terminal log completeness", func() validator {
			a := validAttempt()
			a.State = AttemptSucceeded
			a.LogComplete = ptr(false)
			return a
		}, true},
		{"attempt log completeness before terminal", func() validator {
			a := validAttempt()
			a.LogComplete = ptr(true)
			return a
		}, false},
		{"attempt negative duration", func() validator {
			a := validAttempt()
			a.State = AttemptSucceeded
			a.MeasuredDurationMS = ptr(int64(-1))
			return a
		}, false},
		{"attempt terminal outcome", func() validator {
			a := validAttempt()
			a.State = AttemptSucceeded
			a.OutcomeClass = ptr(OutcomeClassPassed)
			return a
		}, true},
		{"attempt outcome before terminal", func() validator {
			a := validAttempt()
			a.OutcomeClass = ptr(OutcomeClassPassed)
			return a
		}, false},
		{"attempt outcome state mismatch", func() validator {
			a := validAttempt()
			a.State = AttemptSucceeded
			a.OutcomeClass = ptr(OutcomeClassMissingEvidence)
			return a
		}, false},
		{"attempt invalid outcome class", func() validator {
			a := validAttempt()
			a.State = AttemptFailed
			a.OutcomeClass = ptr(OutcomeClass("green"))
			return a
		}, false},
		{"attempt bad fence", func() validator {
			a := validAttempt()
			a.FenceToken = 0
			return a
		}, false},
		{"attempt bad handoff", func() validator {
			a := validAttempt()
			a.HandoffMode = "vm"
			return a
		}, false},
		// DecisionTrace
		{"trace valid", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				FromSystemID: ptr("sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"), ToSystemID: nil,
				Candidates: []TraceCandidate{{
					SystemID: "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", ScoreMicro: 7,
					Subscores: map[string]int64{}, RejectionReasons: []string{},
				}},
			}
		}, true},
		{"trace nil subscores", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Candidates: []TraceCandidate{{
					SystemID: "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", RejectionReasons: []string{},
				}},
			}
		}, false},
		// Budget
		{"budget valid", func() validator {
			return &Budget{Envelope: env("bud"), Unit: UnitUSDMicro, Window: WindowRolling24h, Limit: 10}
		}, true},
		{"budget bad unit", func() validator {
			return &Budget{Envelope: env("bud"), Unit: "eur", Window: WindowTotal, Limit: 10}
		}, false},
		{"budget bad window", func() validator {
			return &Budget{Envelope: env("bud"), Unit: UnitCredits, Window: "weekly", Limit: 10}
		}, false},
		// RateCard
		{"ratecard valid", func() validator {
			return &RateCard{
				Envelope: env("prc"), Unit: UnitMinutes, Source: RateCardAPI, EffectiveAt: t0,
			}
		}, true},
		{"ratecard bad source", func() validator {
			return &RateCard{
				Envelope: env("prc"), Unit: UnitCredits, Source: "guess", EffectiveAt: t0,
			}
		}, false},
		// TenantQuota
		{"quota valid", func() validator {
			return &TenantQuota{Envelope: env("qta"), TenantID: "t1"}
		}, true},
		{"quota negative", func() validator {
			return &TenantQuota{Envelope: env("qta"), TenantID: "t1", MaxAPIRPS: -1}
		}, false},
		// Approval
		{"approval valid", func() validator {
			return &Approval{
				Envelope: env("apr"), Action: ApprovalDeployProd,
				ResourceID: "x", Status: ApprovalPending,
			}
		}, true},
		{"approval bad action", func() validator {
			return &Approval{
				Envelope: env("apr"), Action: "any:thing",
				ResourceID: "x", Status: ApprovalPending,
			}
		}, false},
		{"approval empty reviewer", func() validator {
			return &Approval{
				Envelope: env("apr"), Action: ApprovalDLQReplay,
				ResourceID: "x", Status: ApprovalApproved, Reviewer: ptr(""),
			}
		}, false},
		// ExclusiveLease
		{"lease valid", func() validator {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:prod:api",
				HolderID: "h", FenceToken: 2, ExpiresAt: t0,
			}
		}, true},
		{"worker lease valid", func() validator {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "worker:smart-ci-evidence:projection",
				HolderID: "h", FenceToken: 2, ExpiresAt: t0,
			}
		}, true},
		{"lease bad key", func() validator {
			l := &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:onlyenv:",
				HolderID: "h", FenceToken: 2, ExpiresAt: t0,
			}
			return l
		}, false},
		{"lease bad key prefix", func() validator {
			l := &ExclusiveLease{
				Envelope: env("exl"), Key: "lock:a:b",
				HolderID: "h", FenceToken: 2, ExpiresAt: t0,
			}
			return l
		}, false},
		{"lease bad key extra", func() validator {
			l := &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:a:b:c",
				HolderID: "h", FenceToken: 2, ExpiresAt: t0,
			}
			return l
		}, false},
		// WebhookDestination
		{"webhook valid", func() validator {
			return &WebhookDestination{
				Envelope: env("sub"), Endpoint: "https://hook.example/x",
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"}, EventTypes: []string{"job.done"},
			}
		}, true},
		{"webhook bad ref", func() validator {
			return &WebhookDestination{
				Envelope: env("sub"), Endpoint: "https://hook.example",
				SecretRefs: []string{"sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"}, EventTypes: []string{},
			}
		}, false},
		// Event
		{"event min shard", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "job.succeeded", Shard: int64(EventShardMin),
				Data: map[string]any{},
			}
		}, true},
		{"event valid", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "job.succeeded", Shard: int64(EventShardMax),
				Data: map[string]any{},
			}
		}, true},
		{"event shard overflow", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "t", Shard: int64(EventShardMax + 1), Data: map[string]any{},
			}
		}, false},
		{"event shard underflow", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "t", Shard: int64(EventShardMin - 1), Data: map[string]any{},
			}
		}, false},
		{"event nil data", func() validator {
			return &Event{Envelope: env("evt"), Type: "t", Shard: 0}
		}, false},
		// SyncProposal
		{"proposal valid", func() validator {
			return &SyncProposal{
				ID: "sp1", Source: "https://x.example", ObservedAt: t0, State: ProposalPending,
			}
		}, true},
		{"proposal bad state", func() validator {
			return &SyncProposal{
				ID: "sp1", Source: "https://x.example", ObservedAt: t0, State: "limbo",
			}
		}, false},
		// BudgetReservation
		{"reservation valid", func() validator {
			return &BudgetReservation{
				ID: "r1", BudgetID: "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				EstimatedUnits: 3, ExpiresAtMs: 10, State: ReservationReserved,
			}
		}, true},
		{"reservation zero est", func() validator {
			return &BudgetReservation{
				ID: "r1", BudgetID: "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				ExpiresAtMs: 10, State: ReservationReserved,
			}
		}, false},
		{"reservation bad budget", func() validator {
			return &BudgetReservation{
				ID: "r1", BudgetID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				EstimatedUnits: 1, ExpiresAtMs: 10, State: ReservationReserved,
			}
		}, false},
		{"reservation bad state", func() validator {
			return &BudgetReservation{
				ID: "r1", BudgetID: "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				EstimatedUnits: 1, ExpiresAtMs: 10, State: "open",
			}
		}, false},
		{"registration bad status", func() validator {
			return &Registration{
				Envelope: env("reg"), Status: "maybe",
				Resources: Resources{CPUMillis: 1, MemoryBytes: 1}, Capabilities: []string{},
			}
		}, false},
		{"source empty label value", func() validator {
			return &Source{
				Envelope: env("src"), TrustTier: "t",
				SecretRef:    "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				LabelMapping: map[string]string{"k": ""},
			}
		}, false},
		{"profile nil inner spec", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				SpecsByIsolation: map[string]map[string]any{"x": nil},
				DefaultResources: Resources{CPUMillis: 1, MemoryBytes: 1},
				TimeoutSec:       1, CachePolicy: "x", AllowedSecretRefs: []string{},
			}
		}, false},
		{"job bad override", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
				ResourcesOverride: &Resources{},
			}
			return j
		}, false},
		{"trace bad candidate ref", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Candidates: []TraceCandidate{{
					SystemID:  "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
					Subscores: map[string]int64{}, RejectionReasons: []string{},
				}},
			}
		}, false},
		{"trace bad from ref", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				FromSystemID: ptr("job_01ARZ3NDEKTSV4RRFFQ69G5FAV"), Candidates: []TraceCandidate{},
			}
		}, false},
		{"event bad from ref", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "t", Shard: 0, Data: map[string]any{},
				FromSystemID: ptr("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
		}, false},
		{"event bad to ref", func() validator {
			return &Event{
				Envelope: env("evt"), Type: "t", Shard: 0, Data: map[string]any{},
				ToSystemID: ptr("sys_short"),
			}
		}, false},
		{"proposal empty id", func() validator {
			return &SyncProposal{Source: "https://x.example", ObservedAt: t0, State: ProposalPending}
		}, false},
		{"proposal bad source", func() validator {
			return &SyncProposal{ID: "x", Source: "nope", ObservedAt: t0, State: ProposalPending}
		}, false},
		{"proposal bad observed", func() validator {
			return &SyncProposal{ID: "x", Source: "https://x.example", State: ProposalPending}
		}, false},
		{"webhook nil event types", func() validator {
			return &WebhookDestination{
				Envelope: env("sub"), Endpoint: "https://hook.example",
				SecretRefs: []string{},
			}
		}, false},
		{"secret empty binding", func() validator {
			return &SecretRef{
				Envelope: env("sec"), Provider: SecretEnv, ExternalURI: "x",
				RotationVersion: 1, AllowedBindings: []string{""},
			}
		}, false},
		{"cache empty bucket", func() validator {
			return &CacheStore{
				Envelope: env("csh"), Endpoint: "https://cache.example", Bucket: "",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", PresignTTLSec: 1, PartSizeBytes: 1,
				NamespacePolicy: NamespacePolicy{Trusted: "t", Untrusted: "u"},
			}
		}, false},
		{"cache bad namespace", func() validator {
			return &CacheStore{
				Envelope: env("csh"), Endpoint: "https://cache.example", Bucket: "b",
				SecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", PresignTTLSec: 1, PartSizeBytes: 1,
				NamespacePolicy: NamespacePolicy{Trusted: "", Untrusted: "u"},
			}
		}, false},
		{"policy empty limit name", func() validator {
			p := validPolicy()
			p.Limits[0].Name = ""
			return p
		}, false},
		{"policy neg limit value", func() validator {
			p := validPolicy()
			p.Limits[0].Value = -1
			return p
		}, false},
		{"policy empty limit unit", func() validator {
			p := validPolicy()
			p.Limits[0].Unit = ""
			return p
		}, false},
		{"policy neg burst", func() validator {
			p := validPolicy()
			p.BurstHoldSec = -1
			return p
		}, false},
		{"policy zero heartbeat", func() validator {
			p := validPolicy()
			p.HeartbeatIntervalMs = 0
			return p
		}, false},
		{"system bad pool ref", func() validator {
			s := validSystem()
			s.PoolID = "pol_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			return s
		}, false},
		{"system bad budget ref", func() validator {
			s := validSystem()
			s.BudgetRef = ptr("prc_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			return s
		}, false},
		{"system bad secret ref", func() validator {
			s := validSystem()
			s.SecretRef = ptr("bud_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			return s
		}, false},
		{"system zero concurrency", func() validator {
			s := validSystem()
			s.MaxConcurrency = 0
			return s
		}, false},
		{"system empty trust policy", func() validator {
			s := validSystem()
			s.TrustPolicy = ""
			return s
		}, false},
		{"system neg burst max", func() validator {
			s := validSystem()
			s.MaxBurstStartsPerMinute = ptr(int64(-1))
			return s
		}, false},
		{"system empty label", func() validator {
			s := validSystem()
			s.Labels = []string{""}
			return s
		}, false},
		{"pool empty name", func() validator {
			return &Pool{Envelope: env("polp"), Tiers: []PoolTier{}}
		}, false},
		{"attempt bad job ref", func() validator {
			a := validAttempt()
			a.JobID = "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			return a
		}, false},
		{"attempt bad system ref", func() validator {
			a := validAttempt()
			a.SystemID = "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			return a
		}, false},
		{"attempt zero lease", func() validator {
			a := validAttempt()
			a.LeaseExpiresAtMs = 0
			return a
		}, false},
		{"attempt empty isolation", func() validator {
			a := validAttempt()
			a.IsolationClass = ""
			return a
		}, false},
		{"attempt zero est", func() validator {
			a := validAttempt()
			a.EstimatedUnits = 0
			return a
		}, false},
		{"attempt neg measured", func() validator {
			a := validAttempt()
			a.MeasuredUsage = ptr(int64(-1))
			return a
		}, false},
		{"attempt bad state", func() validator {
			a := validAttempt()
			a.State = "stuck"
			return a
		}, false},
		{"job empty tenant", func() validator {
			j := &Job{
				Envelope: env("job"), PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			return j
		}, false},
		{"job bad pool", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			return j
		}, false},
		{"job bad source", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			return j
		}, false},
		{"job bad profile", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			return j
		}, false},
		{"job empty trust tier", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				IdempotencyKey: "k", State: JobQueued,
			}
			return j
		}, false},
		{"job empty idem key", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", State: JobQueued,
			}
			return j
		}, false},
		{"trace nil candidates", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			}
		}, false},
		{"trace nil rejection", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Candidates: []TraceCandidate{{
					SystemID: "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", Subscores: map[string]int64{},
				}},
			}
		}, false},
		{"budget zero limit", func() validator {
			return &Budget{Envelope: env("bud"), Unit: UnitCredits, Window: WindowTotal}
		}, false},
		{"budget neg reserved", func() validator {
			return &Budget{Envelope: env("bud"), Unit: UnitCredits, Window: WindowTotal, Limit: 1, Reserved: -1}
		}, false},
		{"budget neg spent", func() validator {
			return &Budget{Envelope: env("bud"), Unit: UnitCredits, Window: WindowTotal, Limit: 1, Spent: -1}
		}, false},
		{"ratecard neg multiplier", func() validator {
			return &RateCard{
				Envelope: env("prc"), Unit: UnitMinutes, UnitMultiplier: -0.1,
				Source: RateCardDocs, EffectiveAt: t0,
			}
		}, false},
		{"ratecard neg allowance", func() validator {
			return &RateCard{
				Envelope: env("prc"), Unit: UnitMinutes, FreeAllowance: -1,
				Source: RateCardDocs, EffectiveAt: t0,
			}
		}, false},
		{"ratecard bad effective", func() validator {
			return &RateCard{
				Envelope: env("prc"), Unit: UnitMinutes, Source: RateCardDocs,
			}
		}, false},
		{"quota empty tenant", func() validator {
			return &TenantQuota{Envelope: env("qta")}
		}, false},
		{"quota neg spend", func() validator {
			return &TenantQuota{Envelope: env("qta"), TenantID: "t", MaxBurstSpendUSD24h: -0.5}
		}, false},
		{"quota neg ws", func() validator {
			return &TenantQuota{Envelope: env("qta"), TenantID: "t", MaxActiveWSStreams: -1}
		}, false},
		{"quota neg queued", func() validator {
			return &TenantQuota{Envelope: env("qta"), TenantID: "t", MaxQueuedJobs: -1}
		}, false},
		{"approval empty resource", func() validator {
			return &Approval{
				Envelope: env("apr"), Action: ApprovalDeployProd, Status: ApprovalPending,
			}
		}, false},
		{"approval bad status", func() validator {
			return &Approval{
				Envelope: env("apr"), Action: ApprovalDeployProd,
				ResourceID: "x", Status: "vetoed",
			}
		}, false},
		{"lease empty holder", func() validator {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:a:b",
				FenceToken: 1, ExpiresAt: t0,
			}
		}, false},
		{"lease zero fence", func() validator {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:a:b", HolderID: "h",
				ExpiresAt: t0,
			}
		}, false},
		{"lease bad expiry", func() validator {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:a:b", HolderID: "h", FenceToken: 1,
			}
		}, false},
		{"webhook bad endpoint", func() validator {
			return &WebhookDestination{
				Envelope: env("sub"), Endpoint: "nohook",
				SecretRefs: []string{}, EventTypes: []string{},
			}
		}, false},
		{"event empty type", func() validator {
			return &Event{Envelope: env("evt"), Shard: 0, Data: map[string]any{}}
		}, false},
		{"event neg shard", func() validator {
			return &Event{Envelope: env("evt"), Type: "t", Shard: -1, Data: map[string]any{}}
		}, false},
		{"profile bad default res", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				SpecsByIsolation: map[string]map[string]any{},
				TimeoutSec:       1, CachePolicy: "x", AllowedSecretRefs: []string{},
			}
		}, false},
		{"profile zero timeout", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				SpecsByIsolation: map[string]map[string]any{},
				DefaultResources: Resources{CPUMillis: 1, MemoryBytes: 1},
				CachePolicy:      "x", AllowedSecretRefs: []string{},
			}
		}, false},
		{"profile empty cache", func() validator {
			return &ExecutionProfile{
				Envelope: env("prf"), PreferredIsolationOrder: []string{},
				SpecsByIsolation: map[string]map[string]any{},
				DefaultResources: Resources{CPUMillis: 1, MemoryBytes: 1},
				TimeoutSec:       1, AllowedSecretRefs: []string{},
			}
		}, false},
		{"rule bad apply profile", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
			}
		}, false},
		{"rule nil weights", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, PsiThresholds: map[string]float64{},
			}
		}, false},
		{"rule neg hysteresis", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
				TierHysteresis: -0.5,
			}
		}, false},
		{"rule bad budget ref", func() validator {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
				BurstBudgetRef: ptr("rul_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			}
		}, false},
		{"trace bad to ref", func() validator {
			return &DecisionTrace{
				Envelope: env("trc"), JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				ToSystemID: ptr("job_01ARZ3NDEKTSV4RRFFQ69G5FAV"), Candidates: []TraceCandidate{},
			}
		}, false},
		// Envelope-level failures (via Job)
		{"envelope bad id", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			j.ID = "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			return j
		}, false},
		{"envelope bad version", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			j.SchemaVersion = "2.0"
			return j
		}, false},
		{"envelope rev zero", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			j.Revision = 0
			return j
		}, false},
		{"envelope non-utc", func() validator {
			j := &Job{
				Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
			}
			j.UpdatedAt = t0.In(time.FixedZone("CET", 3600))
			return j
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.build().Validate()
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok {
				if err == nil {
					t.Fatal("expected validation error")
				}
				if !errors.Is(err, ErrValidation) {
					t.Fatalf("error %v does not unwrap to ErrValidation", err)
				}
			}
		})
	}
}

func TestEntityJSONRoundTrip(t *testing.T) {
	samples := map[string]func() (any, any){
		"policy": func() (any, any) { return validPolicy(), &PlatformPolicy{} },
		"system": func() (any, any) {
			s := validSystem()
			s.Resources.DiskBytes = ptr(int64(5))
			return s, &System{}
		},
		"rule": func() (any, any) {
			return &Rule{
				Envelope: env("rul"), When: map[string]any{"a": 1.0}, Then: map[string]any{},
				PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
			}, &Rule{}
		},
		"attempt": func() (any, any) { return validAttempt(), &Attempt{} },
		"lease": func() (any, any) {
			return &ExclusiveLease{
				Envelope: env("exl"), Key: "deploy:prod:api",
				HolderID: "h", FenceToken: 3, ExpiresAt: t0,
			}, &ExclusiveLease{}
		},
	}
	for name, mk := range samples {
		t.Run(name, func(t *testing.T) {
			in, out := mk()
			raw, err := json.Marshal(in)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, out); err != nil {
				t.Fatal(err)
			}
			again, err := json.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != string(again) {
				t.Fatalf("round trip drift:\n%s\n%s", raw, again)
			}
		})
	}
}

func TestRequiredNullableSerializesNull(t *testing.T) {
	r := &Rule{
		Envelope: env("rul"), When: map[string]any{}, Then: map[string]any{},
		PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", ApplyProfile: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		AllowedIsolation: []string{}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"burst_budget_ref":null`) {
		t.Fatalf("required nullable must serialize as null: %s", raw)
	}
	j := &Job{
		Envelope: env("job"), TenantID: "t", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TrustTier: "t", IdempotencyKey: "k", State: JobQueued,
	}
	raw, err = json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "budget_id") {
		t.Fatalf("optional field must be omitted: %s", raw)
	}
	if !strings.Contains(string(raw), `"schema_version":"1.0"`) {
		t.Fatalf("schema_version missing: %s", raw)
	}
}

func TestNonFiniteDomainNumbers(t *testing.T) {
	for _, val := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if err := checkNonNegFloat(KindRule, "weights.x", val); !errors.Is(err, ErrValidation) {
			t.Errorf("accepted non-finite value %v: %v", val, err)
		}
	}
}

func TestPolicyTimerOverflow(t *testing.T) {
	p := validPolicy()
	p.HeartbeatIntervalMs = math.MaxInt64/3 + 1
	p.RunningLeaseTTLMs = math.MaxInt64
	p.AcceptTTLMs = math.MaxInt64
	if err := p.Validate(); !errors.Is(err, ErrValidation) {
		t.Fatalf("accepted overflowing timer requirement: %v", err)
	}
}

func TestProposalStateIsInternal(t *testing.T) {
	data, err := json.Marshal(SyncProposal{State: ProposalState("pending")})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["state"]; ok {
		t.Fatalf("internal state leaked onto the wire: %s", data)
	}
}

func TestJobRetryOfJobIDValidation(t *testing.T) {
	base := func() *Job {
		return &Job{
			Envelope:       env("job"),
			TenantID:       "t1",
			PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    HandoffExternalCI,
			EstimatedUnits: 1,
			IdempotencyKey: "k-retry",
			State:          JobQueued,
		}
	}

	valid := base()
	valid.RetryOfJobID = ptr("job_01ARZ3NDEKTSV4RRFFQ69G5FAW")
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid retry_of_job_id rejected: %v", err)
	}

	wrongPrefix := base()
	wrongPrefix.RetryOfJobID = ptr("polp_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err := wrongPrefix.Validate(); err == nil {
		t.Fatal("wrong prefix retry_of_job_id unexpectedly accepted")
	}

	selfRef := base()
	selfRef.RetryOfJobID = ptr(selfRef.ID)
	if err := selfRef.Validate(); err == nil {
		t.Fatal("self-referencing retry_of_job_id unexpectedly accepted")
	}
}
