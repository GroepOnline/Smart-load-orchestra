package ilbopt

import "github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"

func configFromSettings(s ilboptcore.Settings) Config {
	return Config{
		Iterations:     s.Iterations,
		Seed:           s.Seed,
		StepScale:      s.StepScale,
		MinImprovement: s.MinImprovement,
		Objective:      s.Objective,
		Bounds:         s.Bounds,
	}
}

func mustDefaultConfig() Config {
	return configFromSettings(ilboptcore.DefaultSettings())
}

// ParseConfig decodes and validates a JSON optimizer configuration document.
func ParseConfig(raw []byte) (Config, error) {
	s, err := ilboptcore.ParseSettings(raw)
	if err != nil {
		return Config{}, err
	}
	return configFromSettings(s), nil
}

// LoadConfig reads, decodes, and validates an optimizer configuration JSON file.
func LoadConfig(path string) (Config, error) {
	s, err := ilboptcore.LoadSettings(path)
	if err != nil {
		return Config{}, err
	}
	return configFromSettings(s), nil
}
