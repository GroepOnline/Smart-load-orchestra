package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type policyWeightsDTO struct {
	Fit      float64 `json:"fit" yaml:"fit"`
	Load     float64 `json:"load" yaml:"load"`
	Pressure float64 `json:"pressure" yaml:"pressure"`
	Latency  float64 `json:"latency" yaml:"latency"`
	Health   float64 `json:"health" yaml:"health"`
	Cost     float64 `json:"cost" yaml:"cost"`
}

type policyPSILimitsDTO struct {
	CPUAvg10            *int64 `json:"cpu_avg10,omitempty" yaml:"cpu_avg10,omitempty"`
	MemoryAvg10         *int64 `json:"memory_avg10,omitempty" yaml:"memory_avg10,omitempty"`
	IOAvg10             *int64 `json:"io_avg10,omitempty" yaml:"io_avg10,omitempty"`
	CPUAvg10MicroPct    *int64 `json:"cpu_avg10_micro_pct,omitempty" yaml:"cpu_avg10_micro_pct,omitempty"`
	MemoryAvg10MicroPct *int64 `json:"memory_avg10_micro_pct,omitempty" yaml:"memory_avg10_micro_pct,omitempty"`
	IOAvg10MicroPct     *int64 `json:"io_avg10_micro_pct,omitempty" yaml:"io_avg10_micro_pct,omitempty"`
	MaxAgeMs            int64  `json:"max_age_ms" yaml:"max_age_ms"`
}

type policyFileDTO struct {
	EWMADecay               float64            `json:"ewma_decay" yaml:"ewma_decay"`
	PeakDecay               float64            `json:"peak_decay" yaml:"peak_decay"`
	UCB1Mu                  float64            `json:"ucb1_mu" yaml:"ucb1_mu"`
	DiscountGamma           float64            `json:"discount_gamma" yaml:"discount_gamma"`
	Weights                 policyWeightsDTO   `json:"weights" yaml:"weights"`
	PSILimits               policyPSILimitsDTO `json:"psi_limits" yaml:"psi_limits"`
	MaxErrorStreak          int64              `json:"max_error_streak" yaml:"max_error_streak"`
	ErrorStreakCooldownMs   int64              `json:"error_streak_cooldown_ms" yaml:"error_streak_cooldown_ms"`
	LatencySaturationMs     int64              `json:"latency_saturation_ms" yaml:"latency_saturation_ms"`
	CostSaturationUnits     float64            `json:"cost_saturation_units" yaml:"cost_saturation_units"`
	FitSaturation           float64            `json:"fit_saturation" yaml:"fit_saturation"`
	TierHysteresis          float64            `json:"tier_hysteresis" yaml:"tier_hysteresis"`
	TopKPerBudget           int                `json:"top_k_per_budget" yaml:"top_k_per_budget"`
	MaxBurstStartsPerMinute int64              `json:"max_burst_starts_per_minute" yaml:"max_burst_starts_per_minute"`
	SourceClassCaps         map[string]int64   `json:"source_class_caps" yaml:"source_class_caps"`
	MinEstimatedUnits       int64              `json:"min_estimated_units" yaml:"min_estimated_units"`
}

type canonicalPSILimits struct {
	CPUAvg10    int64 `json:"cpu_avg10"`
	MemoryAvg10 int64 `json:"memory_avg10"`
	IOAvg10     int64 `json:"io_avg10"`
	MaxAgeMs    int64 `json:"max_age_ms"`
}

type canonicalPolicy struct {
	EWMADecay               float64            `json:"ewma_decay"`
	PeakDecay               float64            `json:"peak_decay"`
	UCB1Mu                  float64            `json:"ucb1_mu"`
	DiscountGamma           float64            `json:"discount_gamma"`
	Weights                 policyWeightsDTO   `json:"weights"`
	PSILimits               canonicalPSILimits `json:"psi_limits"`
	MaxErrorStreak          int64              `json:"max_error_streak"`
	ErrorStreakCooldownMs   int64              `json:"error_streak_cooldown_ms"`
	LatencySaturationMs     int64              `json:"latency_saturation_ms"`
	CostSaturationUnits     float64            `json:"cost_saturation_units"`
	FitSaturation           float64            `json:"fit_saturation"`
	TierHysteresis          float64            `json:"tier_hysteresis"`
	TopKPerBudget           int                `json:"top_k_per_budget"`
	MaxBurstStartsPerMinute int64              `json:"max_burst_starts_per_minute"`
	SourceClassCaps         map[string]int64   `json:"source_class_caps"`
	MinEstimatedUnits       int64              `json:"min_estimated_units"`
}

func pickInt64Alias(primary, alias *int64, name string) (int64, error) {
	if primary != nil && alias != nil && *primary != *alias {
		return 0, fmt.Errorf("conflicting values for %s (%d vs %d)", name, *primary, *alias)
	}
	if primary != nil {
		return *primary, nil
	}
	if alias != nil {
		return *alias, nil
	}
	return 0, nil
}

func (dto policyFileDTO) toPolicyConfig() (ilb.PolicyConfig, error) {
	cpu, err := pickInt64Alias(dto.PSILimits.CPUAvg10, dto.PSILimits.CPUAvg10MicroPct, "psi_limits.cpu_avg10")
	if err != nil {
		return ilb.PolicyConfig{}, err
	}
	mem, err := pickInt64Alias(dto.PSILimits.MemoryAvg10, dto.PSILimits.MemoryAvg10MicroPct, "psi_limits.memory_avg10")
	if err != nil {
		return ilb.PolicyConfig{}, err
	}
	ioLim, err := pickInt64Alias(dto.PSILimits.IOAvg10, dto.PSILimits.IOAvg10MicroPct, "psi_limits.io_avg10")
	if err != nil {
		return ilb.PolicyConfig{}, err
	}
	pol := ilb.PolicyConfig{
		EWMADecay:     dto.EWMADecay,
		PeakDecay:     dto.PeakDecay,
		UCB1Mu:        dto.UCB1Mu,
		DiscountGamma: dto.DiscountGamma,
		Weights: ilb.Weights{
			Fit:      dto.Weights.Fit,
			Load:     dto.Weights.Load,
			Pressure: dto.Weights.Pressure,
			Latency:  dto.Weights.Latency,
			Health:   dto.Weights.Health,
			Cost:     dto.Weights.Cost,
		},
		PSILimits: ilb.PSILimits{
			CPUAvg10:    cpu,
			MemoryAvg10: mem,
			IOAvg10:     ioLim,
			MaxAgeMs:    dto.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak:          dto.MaxErrorStreak,
		ErrorStreakCooldownMs:   dto.ErrorStreakCooldownMs,
		LatencySaturationMs:     dto.LatencySaturationMs,
		CostSaturationUnits:     dto.CostSaturationUnits,
		FitSaturation:           dto.FitSaturation,
		TierHysteresis:          dto.TierHysteresis,
		TopKPerBudget:           dto.TopKPerBudget,
		MaxBurstStartsPerMinute: dto.MaxBurstStartsPerMinute,
		SourceClassCaps:         dto.SourceClassCaps,
		MinEstimatedUnits:       dto.MinEstimatedUnits,
	}
	if err := pol.Validate(); err != nil {
		return ilb.PolicyConfig{}, fmt.Errorf("invalid policy config: %w", err)
	}
	return pol, nil
}

func decodePolicyBytes(path string, raw []byte) (policyFileDTO, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return policyFileDTO{}, fmt.Errorf("policy file %s is empty", path)
	}
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".json" || (ext == "" && trimmed[0] == '{') {
		return decodeJSONPolicy(path, trimmed)
	}
	return decodeYAMLPolicy(path, trimmed)
}

func decodeJSONPolicy(path string, trimmed []byte) (policyFileDTO, error) {
	topDec := json.NewDecoder(bytes.NewReader(trimmed))
	var top map[string]json.RawMessage
	if err := topDec.Decode(&top); err != nil {
		return policyFileDTO{}, fmt.Errorf("decode JSON policy %s: %w", path, err)
	}
	if err := topDec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return policyFileDTO{}, fmt.Errorf("policy file %s has trailing JSON data", path)
	}
	payload := trimmed
	if ilbRaw, ok := top["ilb"]; ok {
		ilbTrimmed := bytes.TrimSpace(ilbRaw)
		if len(ilbTrimmed) == 0 || bytes.Equal(ilbTrimmed, []byte("null")) {
			return policyFileDTO{}, fmt.Errorf("decode JSON policy %s: ilb section is empty or null", path)
		}
		payload = ilbTrimmed
	}
	var dto policyFileDTO
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&dto); err != nil {
		return policyFileDTO{}, fmt.Errorf("decode JSON policy %s: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return policyFileDTO{}, fmt.Errorf("policy file %s has trailing JSON data", path)
	}
	return dto, nil
}

func decodeYAMLPolicy(path string, trimmed []byte) (policyFileDTO, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(trimmed, &root); err != nil {
		return policyFileDTO{}, fmt.Errorf("decode YAML policy %s: %w", path, err)
	}
	payload := trimmed
	if ilbNode, ok := findYAMLMappingKey(&root, "ilb"); ok {
		if ilbNode.Kind == 0 || ilbNode.Tag == "!!null" {
			return policyFileDTO{}, fmt.Errorf("decode YAML policy %s: ilb section is empty or null", path)
		}
		encoded, err := yaml.Marshal(ilbNode)
		if err != nil {
			return policyFileDTO{}, fmt.Errorf("decode YAML policy %s: marshal ilb section: %w", path, err)
		}
		payload = encoded
	}
	var dto policyFileDTO
	dec := yaml.NewDecoder(bytes.NewReader(payload))
	dec.KnownFields(true)
	if err := dec.Decode(&dto); err != nil {
		return policyFileDTO{}, fmt.Errorf("decode YAML policy %s: %w", path, err)
	}
	return dto, nil
}

func findYAMLMappingKey(root *yaml.Node, key string) (*yaml.Node, bool) {
	doc := root
	if doc.Kind == yaml.DocumentNode && len(doc.Content) > 0 {
		doc = doc.Content[0]
	}
	if doc.Kind != yaml.MappingNode {
		return nil, false
	}
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if doc.Content[i].Value == key {
			return doc.Content[i+1], true
		}
	}
	return nil, false
}

func toCanonicalPolicy(pol ilb.PolicyConfig) canonicalPolicy {
	return canonicalPolicy{
		EWMADecay:     pol.EWMADecay,
		PeakDecay:     pol.PeakDecay,
		UCB1Mu:        pol.UCB1Mu,
		DiscountGamma: pol.DiscountGamma,
		Weights: policyWeightsDTO{
			Fit:      pol.Weights.Fit,
			Load:     pol.Weights.Load,
			Pressure: pol.Weights.Pressure,
			Latency:  pol.Weights.Latency,
			Health:   pol.Weights.Health,
			Cost:     pol.Weights.Cost,
		},
		PSILimits: canonicalPSILimits{
			CPUAvg10:    pol.PSILimits.CPUAvg10,
			MemoryAvg10: pol.PSILimits.MemoryAvg10,
			IOAvg10:     pol.PSILimits.IOAvg10,
			MaxAgeMs:    pol.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak:          pol.MaxErrorStreak,
		ErrorStreakCooldownMs:   pol.ErrorStreakCooldownMs,
		LatencySaturationMs:     pol.LatencySaturationMs,
		CostSaturationUnits:     pol.CostSaturationUnits,
		FitSaturation:           pol.FitSaturation,
		TierHysteresis:          pol.TierHysteresis,
		TopKPerBudget:           pol.TopKPerBudget,
		MaxBurstStartsPerMinute: pol.MaxBurstStartsPerMinute,
		SourceClassCaps:         pol.SourceClassCaps,
		MinEstimatedUnits:       pol.MinEstimatedUnits,
	}
}

func loadPolicy(path string) (ilb.PolicyConfig, string, error) {
	if strings.TrimSpace(path) == "" {
		return ilbsim.DefaultPolicy(), "default", nil
	}
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return ilb.PolicyConfig{}, "", fmt.Errorf("read policy %s: %w", path, err)
	}
	dto, err := decodePolicyBytes(path, raw)
	if err != nil {
		return ilb.PolicyConfig{}, "", err
	}
	pol, err := dto.toPolicyConfig()
	if err != nil {
		return ilb.PolicyConfig{}, "", err
	}
	return pol, filepath.ToSlash(path), nil
}

func policyDigest(pol ilb.PolicyConfig) (string, error) {
	encoded, err := json.Marshal(toCanonicalPolicy(pol))
	if err != nil {
		return "", fmt.Errorf("marshal canonical policy: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func writePolicyJSON(path string, pol ilb.PolicyConfig) error {
	encoded, err := json.MarshalIndent(toCanonicalPolicy(pol), "", "  ")
	if err != nil {
		return fmt.Errorf("marshal policy %s: %w", path, err)
	}
	encoded = append(encoded, '\n')
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if mkErr := os.MkdirAll(dir, 0o750); mkErr != nil {
			return fmt.Errorf("create policy directory %s: %w", dir, mkErr)
		}
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		return fmt.Errorf("write policy %s: %w", path, err)
	}
	return nil
}
