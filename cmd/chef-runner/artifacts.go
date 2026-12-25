package main

import (
	"flag"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

type artifactFlags struct {
	dir          *string
	maxFiles     *int
	maxFileBytes *int64
	maxBytes     *int64
}

func registerArtifactFlags(fs *flag.FlagSet) artifactFlags {
	return artifactFlags{
		dir:          fs.String("artifact-dir", "", "absolute staging root for per-attempt CHEF_ARTIFACT_DIR uploads"),
		maxFiles:     fs.Int("artifact-max-files", 0, "maximum number of regular files uploaded per attempt (0 = unlimited)"),
		maxFileBytes: fs.Int64("artifact-max-file-bytes", 0, "maximum single artifact file size in bytes (0 = unlimited)"),
		maxBytes:     fs.Int64("artifact-max-bytes", 0, "maximum cumulative artifact bytes uploaded per attempt (0 = unlimited)"),
	}
}

type artifactCLIInput struct {
	dir          string
	maxFiles     int
	maxFileBytes int64
	maxBytes     int64
}

func (f artifactFlags) input() artifactCLIInput {
	return artifactCLIInput{
		dir:          *f.dir,
		maxFiles:     *f.maxFiles,
		maxFileBytes: *f.maxFileBytes,
		maxBytes:     *f.maxBytes,
	}
}

func (in artifactCLIInput) config() runtime.ArtifactConfig {
	return runtime.ArtifactConfig{
		Dir:          in.dir,
		MaxFiles:     in.maxFiles,
		MaxFileBytes: in.maxFileBytes,
		MaxBytes:     in.maxBytes,
	}
}

func validateArtifactOnlyFlags(fs *flag.FlagSet, executes bool) error {
	if executes {
		return nil
	}
	var badFlag string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "artifact-dir", "artifact-max-files", "artifact-max-file-bytes", "artifact-max-bytes":
			if badFlag == "" {
				badFlag = "--" + f.Name
			}
		}
	})
	if badFlag != "" {
		return fmt.Errorf("%s requires --run-attempt, --run-next or --daemon", badFlag)
	}
	return nil
}

func validateArtifactInput(in artifactCLIInput) error {
	return validateArtifactInputForMode(in, false)
}

func validateArtifactInputForMode(in artifactCLIInput, deriveEnabled bool) error {
	if in.maxFiles < 0 {
		return fmt.Errorf("--artifact-max-files must be >= 0")
	}
	if in.maxFileBytes < 0 {
		return fmt.Errorf("--artifact-max-file-bytes must be >= 0")
	}
	if in.maxBytes < 0 {
		return fmt.Errorf("--artifact-max-bytes must be >= 0")
	}
	if in.dir == "" {
		if !deriveEnabled && (in.maxFiles > 0 || in.maxFileBytes > 0 || in.maxBytes > 0) {
			return fmt.Errorf("--artifact-max-files, --artifact-max-file-bytes and --artifact-max-bytes require --artifact-dir")
		}
		return nil
	}
	for _, r := range in.dir {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("--artifact-dir contains a control character")
		}
	}
	if !filepath.IsAbs(in.dir) {
		return fmt.Errorf("--artifact-dir must be an absolute path")
	}
	return nil
}

func csvValues(raw string) []string {
	values := make([]string, 0)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			values = append(values, item)
		}
	}
	return values
}
