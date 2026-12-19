package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var (
	verifyChecks = []string{
		"verify",
		"verify (amd64)",
		"verify (arm64)",
		"verify-cluster",
		"verify-cluster (arm64)",
	}
	validProfileRe = regexp.MustCompile(`^m[0-4]$`)
)

type checkRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	HeadSHA    string `json:"head_sha"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	App        struct {
		Slug string `json:"slug"`
	} `json:"app"`
}

type milestoneEvidence struct {
	SchemaVersion  int      `json:"schema_version"`
	SHA            string   `json:"sha"`
	RunID          int64    `json:"run_id"`
	Profile        string   `json:"profile"`
	RequiredChecks []string `json:"required_checks"`
}

func requiredCheckSet() map[string]bool {
	m := make(map[string]bool, len(verifyChecks)+1)
	for _, name := range verifyChecks {
		m[name] = true
	}
	m["Structural hygiene"] = true
	return m
}

func parseLatestCheckRuns(in io.Reader, targetSHA string) (map[string]checkRun, error) {
	latest := make(map[string]checkRun)
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var run checkRun
		if err := json.Unmarshal([]byte(line), &run); err != nil {
			return nil, fmt.Errorf("parse check-run JSON: %w", err)
		}
		if run.HeadSHA != targetSHA || run.App.Slug != "github-actions" {
			continue
		}
		if prev, ok := latest[run.Name]; !ok || run.ID > prev.ID {
			latest[run.Name] = run
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read check-runs: %w", err)
	}
	return latest, nil
}

func validateCheckRuns(in io.Reader, stdout, stderr io.Writer, targetSHA string) int {
	latest, err := parseLatestCheckRuns(in, targetSHA)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	required := requiredCheckSet()
	names := make([]string, 0, len(required))
	for name := range required {
		names = append(names, name)
	}
	sort.Strings(names)

	var missing []string
	for _, name := range names {
		run, ok := latest[name]
		if !ok {
			missing = append(missing, fmt.Sprintf("%s: missing", name))
			continue
		}
		if run.Status != "completed" || run.Conclusion != "success" {
			conclusion := run.Conclusion
			if conclusion == "" {
				conclusion = "None"
			}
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

func checkPending(in io.Reader, stderr io.Writer, targetSHA string) int {
	latest, err := parseLatestCheckRuns(in, targetSHA)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	required := requiredCheckSet()
	for name, run := range latest {
		if !required[name] {
			continue
		}
		if run.Status == "completed" && run.Conclusion != "success" {
			return 1
		}
	}
	return 0
}

func validateEvidenceFile(path, targetSHA string, runID int64, expectedProfile string, stdout, stderr io.Writer) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	var evidence milestoneEvidence
	if err := json.Unmarshal(raw, &evidence); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	problems := evaluateEvidence(evidence, targetSHA, runID, expectedProfile)
	if len(problems) > 0 {
		_, _ = fmt.Fprintln(stderr, "invalid milestone release evidence:")
		for _, p := range problems {
			_, _ = fmt.Fprintf(stderr, "- %s\n", p)
		}
		return 1
	}
	_, _ = fmt.Fprintln(stdout, evidence.Profile)
	return 0
}

func evaluateEvidence(evidence milestoneEvidence, targetSHA string, runID int64, expectedProfile string) []string {
	var problems []string
	if evidence.SchemaVersion != 1 {
		problems = append(problems, "schema_version is not 1")
	}
	if evidence.SHA != targetSHA {
		problems = append(problems, fmt.Sprintf("sha=%s does not match release target", evidence.SHA))
	}
	if evidence.RunID != runID {
		problems = append(problems, "run_id does not match the selected verification run")
	}
	checkSet := make(map[string]bool, len(evidence.RequiredChecks))
	for _, c := range evidence.RequiredChecks {
		checkSet[c] = true
	}
	for _, want := range verifyChecks {
		if !checkSet[want] {
			problems = append(problems, "required_checks does not cover every verification job")
			break
		}
	}
	if !validProfileRe.MatchString(evidence.Profile) {
		problems = append(problems, fmt.Sprintf("invalid cumulative profile %q", evidence.Profile))
	} else if expectedProfile != "" {
		if !validProfileRe.MatchString(expectedProfile) {
			problems = append(problems, fmt.Sprintf("invalid expected profile %q", expectedProfile))
		} else {
			actualRank, _ := strconv.Atoi(evidence.Profile[1:])
			expectedRank, _ := strconv.Atoi(expectedProfile[1:])
			if actualRank < expectedRank {
				problems = append(problems, fmt.Sprintf("tag requires at least %s, evidence has %s", expectedProfile, evidence.Profile))
			}
		}
	}
	return problems
}

func run(args []string, in io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("validate-release-evidence", flag.ContinueOnError)
	fs.SetOutput(stderr)
	targetSHA := fs.String("target-sha", "", "release target commit SHA")
	checkRunsFlag := fs.Bool("check-runs", false, "validate check-runs JSONL from stdin")
	checkPendingFlag := fs.Bool("check-pending", false, "exit 0 if no required check has terminally failed, 1 otherwise")
	evidencePath := fs.String("evidence", "", "path to milestone-evidence.json")
	runID := fs.Int64("run-id", -1, "verification workflow run ID")
	expectedProfile := fs.String("expected-profile", "", "expected cumulative profile (m0..m4)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *targetSHA == "" {
		_, _ = fmt.Fprintln(stderr, "--target-sha is required")
		return 2
	}
	modes := 0
	if *checkRunsFlag {
		modes++
	}
	if *checkPendingFlag {
		modes++
	}
	if *evidencePath != "" {
		modes++
	}
	if modes != 1 {
		_, _ = fmt.Fprintln(stderr, "exactly one of --check-runs, --check-pending, or --evidence is required")
		return 2
	}
	if *checkRunsFlag {
		return validateCheckRuns(in, stdout, stderr, *targetSHA)
	}
	if *checkPendingFlag {
		return checkPending(in, stderr, *targetSHA)
	}
	if *runID < 0 {
		_, _ = fmt.Fprintln(stderr, "--run-id is required with --evidence")
		return 2
	}
	return validateEvidenceFile(*evidencePath, *targetSHA, *runID, *expectedProfile, stdout, stderr)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
