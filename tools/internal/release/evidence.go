// Package release implements release evidence validation, milestone evidence writing,
// workflow run sorting, buildx digest extraction, and GHCR tag verification.
package release

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// VerifyChecks lists the required verification job names for milestone evidence.
var VerifyChecks = []string{
	"verify (amd64)",
	"verify (arm64)",
	"verify-cluster",
	"verify-cluster (arm64)",
	"verify",
}

// ValidProfileRe matches the allowed cumulative milestone profiles (m0..m4).
var ValidProfileRe = regexp.MustCompile(`^m[0-4]$`)

type checkRunApp struct {
	Slug string `json:"slug"`
}

type checkRun struct {
	ID         int64        `json:"id"`
	Name       string       `json:"name"`
	HeadSHA    string       `json:"head_sha"`
	Status     string       `json:"status"`
	Conclusion *string      `json:"conclusion"`
	App        *checkRunApp `json:"app"`
}

func latestCheckRunsByName(targetSHA string, r io.Reader) (map[string]checkRun, error) {
	latest := make(map[string]checkRun)
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var run checkRun
		if err := json.Unmarshal([]byte(line), &run); err != nil {
			return nil, err
		}
		if run.HeadSHA != targetSHA || run.App == nil || run.App.Slug != "github-actions" {
			continue
		}
		prev, ok := latest[run.Name]
		if !ok || run.ID > prev.ID {
			latest[run.Name] = run
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return latest, nil
}

func requiredCheckNames() []string {
	names := make([]string, 0, len(VerifyChecks)+1)
	names = append(names, VerifyChecks...)
	names = append(names, "Structural hygiene")
	sort.Strings(names)
	return names
}

// CheckRuns reads paginated GitHub check runs as JSON lines from r and verifies
// that all required checks for targetSHA are completed with conclusion success.
func CheckRuns(targetSHA string, r io.Reader, stdout, stderr io.Writer) int {
	latest, err := latestCheckRunsByName(targetSHA, r)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to parse check runs: %v\n", err)
		return 1
	}
	var missing []string
	for _, name := range requiredCheckNames() {
		run, ok := latest[name]
		if !ok {
			missing = append(missing, fmt.Sprintf("%s: missing", name))
			continue
		}
		conclusion := "None"
		if run.Conclusion != nil {
			conclusion = *run.Conclusion
		}
		if run.Status != "completed" || conclusion != "success" {
			missing = append(missing, fmt.Sprintf("%s: %s/%s", name, run.Status, conclusion))
		}
	}
	if len(missing) > 0 {
		_, _ = fmt.Fprintln(stderr, "Release checks failed")
		for _, item := range missing {
			_, _ = fmt.Fprintln(stderr, item)
		}
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "Release target required checks are green")
	return 0
}

// CheckRunsPending inspects JSONL check runs from r and returns 1 if any required
// check for targetSHA has reached a terminal non-success state, or 0 if checks are
// still pending (or all green).
func CheckRunsPending(targetSHA string, r io.Reader, stderr io.Writer) int {
	latest, err := latestCheckRunsByName(targetSHA, r)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to parse check runs: %v\n", err)
		return 1
	}
	required := make(map[string]bool, len(VerifyChecks)+1)
	for _, name := range requiredCheckNames() {
		required[name] = true
	}
	for name, run := range latest {
		if !required[name] {
			continue
		}
		if run.Status == "completed" && (run.Conclusion == nil || *run.Conclusion != "success") {
			return 1
		}
	}
	return 0
}

type milestoneEvidenceRaw struct {
	SchemaVersion  any `json:"schema_version"`
	Profile        any `json:"profile"`
	SHA            any `json:"sha"`
	RunID          any `json:"run_id"`
	RequiredChecks any `json:"required_checks"`
}

// ValidateEvidence validates a milestone-evidence.json file against targetSHA,
// runID, and optional expectedProfile. Prints the validated profile on stdout.
func ValidateEvidence(path, targetSHA string, runID int64, expectedProfile string, stdout, stderr io.Writer) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to read evidence %s: %v\n", path, err)
		return 1
	}
	var evidence milestoneEvidenceRaw
	if err := json.Unmarshal(raw, &evidence); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to parse evidence %s: %v\n", path, err)
		return 1
	}
	problems, profile := checkEvidenceFields(&evidence, targetSHA, runID, expectedProfile)
	if len(problems) > 0 {
		_, _ = fmt.Fprintln(stderr, "invalid milestone release evidence:")
		for _, p := range problems {
			_, _ = fmt.Fprintf(stderr, "- %s\n", p)
		}
		return 1
	}
	_, _ = fmt.Fprintln(stdout, profile)
	return 0
}

func jsonInt64(v any) (int64, bool) {
	f, ok := v.(float64)
	if !ok || f != float64(int64(f)) {
		return 0, false
	}
	return int64(f), true
}

func checkEvidenceFields(ev *milestoneEvidenceRaw, targetSHA string, runID int64, expectedProfile string) ([]string, string) {
	var problems []string
	if sv, ok := jsonInt64(ev.SchemaVersion); !ok || sv != 1 {
		problems = append(problems, "schema_version is not 1")
	}
	if sha, ok := ev.SHA.(string); !ok || sha != targetSHA {
		problems = append(problems, fmt.Sprintf("sha=%v does not match release target", ev.SHA))
	}
	if rid, ok := jsonInt64(ev.RunID); !ok || rid != runID {
		problems = append(problems, "run_id does not match the selected verification run")
	}
	if !coversVerifyChecks(ev.RequiredChecks) {
		problems = append(problems, "required_checks does not cover every verification job")
	}
	profile, profileProblems := validateProfile(ev.Profile, expectedProfile)
	problems = append(problems, profileProblems...)
	return problems, profile
}

func coversVerifyChecks(raw any) bool {
	items, ok := raw.([]any)
	if !ok {
		return false
	}
	present := make(map[string]bool, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok {
			present[s] = true
		}
	}
	for _, name := range VerifyChecks {
		if !present[name] {
			return false
		}
	}
	return true
}

func validateProfile(raw any, expectedProfile string) (string, []string) {
	profile, ok := raw.(string)
	if !ok || !ValidProfileRe.MatchString(profile) {
		return "", []string{fmt.Sprintf("invalid cumulative profile %q", fmt.Sprint(raw))}
	}
	if expectedProfile == "" {
		return profile, nil
	}
	if !ValidProfileRe.MatchString(expectedProfile) {
		return profile, []string{fmt.Sprintf("invalid expected profile %q", expectedProfile)}
	}
	actualRank, _ := strconv.Atoi(profile[1:])
	expectedRank, _ := strconv.Atoi(expectedProfile[1:])
	if actualRank < expectedRank {
		return profile, []string{fmt.Sprintf("tag requires at least %s, evidence has %s", expectedProfile, profile)}
	}
	return profile, nil
}

// MilestoneEvidenceDoc matches the canonical JSON schema written by verify.yml.
// Fields are ordered alphabetically to match Python's json.dump(..., sort_keys=True).
type MilestoneEvidenceDoc struct {
	Profile        string   `json:"profile"`
	RequiredChecks []string `json:"required_checks"`
	RunAttempt     int64    `json:"run_attempt"`
	RunID          int64    `json:"run_id"`
	SHA            string   `json:"sha"`
	SchemaVersion  int      `json:"schema_version"`
	WorkflowURL    string   `json:"workflow_url"`
}

// WriteMilestoneEvidence writes the canonical milestone-evidence.json file.
func WriteMilestoneEvidence(outputPath, profile, sha string, runID, runAttempt int64, workflowURL string) error {
	if !ValidProfileRe.MatchString(profile) {
		return fmt.Errorf("invalid cumulative profile %q", profile)
	}
	doc := MilestoneEvidenceDoc{
		Profile:        profile,
		RequiredChecks: append([]string(nil), VerifyChecks...),
		RunAttempt:     runAttempt,
		RunID:          runID,
		SHA:            sha,
		SchemaVersion:  1,
		WorkflowURL:    workflowURL,
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(outputPath, data, 0o644)
}

type workflowRun struct {
	ID        int64  `json:"id"`
	CreatedAt string `json:"created_at"`
}

// SortWorkflowRuns reads JSONL workflow run objects from r, sorts them by
// (created_at, id) descending, and writes one run ID per line to w.
func SortWorkflowRuns(r io.Reader, w io.Writer) error {
	var runs []workflowRun
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var run workflowRun
		if err := json.Unmarshal([]byte(line), &run); err != nil {
			return err
		}
		runs = append(runs, run)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	sort.Slice(runs, func(i, j int) bool {
		if runs[i].CreatedAt != runs[j].CreatedAt {
			return runs[i].CreatedAt > runs[j].CreatedAt
		}
		return runs[i].ID > runs[j].ID
	})
	for _, run := range runs {
		if _, err := fmt.Fprintln(w, run.ID); err != nil {
			return err
		}
	}
	return nil
}

// ExtractImageDigest reads a docker buildx metadata JSON file and writes the
// validated sha256 containerimage.digest to w.
func ExtractImageDigest(metadataPath string, w io.Writer) error {
	raw, err := os.ReadFile(metadataPath)
	if err != nil {
		return err
	}
	var metadata map[string]any
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return err
	}
	digest, _ := metadata["containerimage.digest"].(string)
	digest = strings.TrimSpace(digest)
	if !strings.HasPrefix(digest, "sha256:") {
		return fmt.Errorf("missing containerimage.digest in buildx metadata: %q", digest)
	}
	_, err = fmt.Fprintln(w, digest)
	return err
}
