package ilbopt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/configs"
)

type fileConfig struct {
	SchemaVersion  int             `json:"schema_version"`
	Iterations     int             `json:"iterations"`
	Seed           uint64          `json:"seed"`
	StepScale      float64         `json:"step_scale"`
	MinImprovement float64         `json:"min_improvement"`
	Objective      ObjectiveConfig `json:"objective"`
	Bounds         SearchBounds    `json:"bounds"`
}

var (
	defaultCfgOnce sync.Once
	defaultCfgVal  Config
	defaultCfgErr  error
)

func mustDefaultConfig() Config {
	defaultCfgOnce.Do(func() {
		defaultCfgVal, defaultCfgErr = ParseConfig(configs.ILBOptimizerJSON)
	})
	if defaultCfgErr != nil {
		panic(fmt.Sprintf("invalid embedded configs/ilb-optimizer.json: %v", defaultCfgErr))
	}
	return defaultCfgVal
}

// ParseConfig decodes and validates a JSON optimizer configuration document.
func ParseConfig(raw []byte) (Config, error) {
	var fc fileConfig
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fc); err != nil {
		return Config{}, fmt.Errorf("decode optimizer config: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("decode optimizer config: unexpected trailing data")
	}
	if fc.SchemaVersion != 1 {
		return Config{}, fmt.Errorf("unsupported optimizer config schema_version %d (want 1)", fc.SchemaVersion)
	}
	cfg := Config{
		Iterations:     fc.Iterations,
		Seed:           fc.Seed,
		StepScale:      fc.StepScale,
		MinImprovement: fc.MinImprovement,
		Objective:      fc.Objective,
		Bounds:         fc.Bounds,
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// LoadConfig reads, decodes, and validates an optimizer configuration JSON file.
func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return Config{}, fmt.Errorf("read optimizer config %s: %w", path, err)
	}
	cfg, err := ParseConfig(raw)
	if err != nil {
		return Config{}, fmt.Errorf("parse optimizer config %s: %w", path, err)
	}
	return cfg, nil
}
