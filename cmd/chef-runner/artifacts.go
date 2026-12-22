package main

import (
	"flag"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

type artifactCLIInput struct {
	maxFiles      *int64
	maxFileBytes  *int64
	maxTotalBytes *int64
}

func registerArtifactFlags(fs *flag.FlagSet) artifactCLIInput {
	return artifactCLIInput{
		maxFiles:      fs.Int64("artifact-max-files", 0, "Class-C maximum number of artifacts uploaded per attempt (0 = uncapped)"),
		maxFileBytes:  fs.Int64("artifact-max-file-bytes", 0, "Class-C maximum single artifact file size in bytes (0 = uncapped)"),
		maxTotalBytes: fs.Int64("artifact-max-total-bytes", 0, "Class-C maximum total artifact upload bytes per attempt (0 = uncapped)"),
	}
}

func (a artifactCLIInput) toLimits() (runtime.ArtifactUploadLimits, error) {
	var limits runtime.ArtifactUploadLimits
	if a.maxFiles != nil {
		limits.MaxFiles = *a.maxFiles
	}
	if a.maxFileBytes != nil {
		limits.MaxFileBytes = *a.maxFileBytes
	}
	if a.maxTotalBytes != nil {
		limits.MaxTotalBytes = *a.maxTotalBytes
	}
	if limits.MaxFiles < 0 {
		return limits, fmt.Errorf("--artifact-max-files must be non-negative")
	}
	if limits.MaxFileBytes < 0 {
		return limits, fmt.Errorf("--artifact-max-file-bytes must be non-negative")
	}
	if limits.MaxTotalBytes < 0 {
		return limits, fmt.Errorf("--artifact-max-total-bytes must be non-negative")
	}
	return limits, nil
}

func buildRunnerConfig(client *runtime.NodeClient, in attemptCLIInput) (runtime.RunnerConfig, error) {
	artifactLimits, err := in.derivation.artifacts.toLimits()
	if err != nil {
		return runtime.RunnerConfig{}, err
	}
	runnerConfig := runtime.RunnerConfig{
		Policy:         in.policy,
		Capacity:       runtime.Capacity{CPUMillis: in.cpuMillis, MemoryBytes: in.memoryBytes, DiskBytes: in.diskBytes},
		AvailableSlots: in.availableSlots,
		Command:        in.command,
		ArtifactLimits: artifactLimits,
	}
	if in.derivation.enabled {
		prepare, err := jobImpactPrepareFromCLI(client, in.derivation)
		if err != nil {
			return runtime.RunnerConfig{}, err
		}
		runnerConfig.Command = nil
		runnerConfig.Prepare = prepare
	}
	return runnerConfig, nil
}
