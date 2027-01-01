package verifygate

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

type domainProofSpec struct {
	label   string
	pkg     string
	pattern string
}

var domainProofSpecs = []domainProofSpec{
	{
		label:   "ilb-simulation-determinism",
		pkg:     "./internal/ilb",
		pattern: `^Test(SimulatorDeterminism|SimulatorLearningAndSafety|DeterministicRepeat|ScorePoolDeterministicRepeat|ScheduleOptimizedEquivalence)$`,
	},
	{
		label:   "bootstrap-golden-determinism",
		pkg:     "./internal/bootstrap",
		pattern: `^Test(GoldenFixtures|ImportIsDeterministic)$`,
	},
	{
		label:   "ilb-numeric-boundaries",
		pkg:     "./internal/ilb",
		pattern: `^Test(DeterministicNumericBoundaries|ISqrtBoundaries|ScorePoolSingleRoundingBoundary|ScorePoolSaturatedBonus|TopKPerBudgetRefEdgeCases)$`,
	},
	{
		label:   "contract-timer-byte-boundaries",
		pkg:     "./tests",
		pattern: `^Test(LeaseTimerBoundaries|BootstrapByteLimits)$`,
	},
	{
		label:   "config-schema-fallback-parity",
		pkg:     "./internal/bootstrap",
		pattern: `^Test(BootstrapConfigsValidateAgainstSchemas|DefaultPoolFallbackAndPoolMetadataSource|DeploymentContractAcceptsCanonicalBootstrap|LoadBootstrapDir)$`,
	},
	{
		label:   "contract-schema-hardcode-parity",
		pkg:     "./tests",
		pattern: `^Test(BootstrapConfigsValidateAgainstSchemas|OpenAPISchemaParity|ControlSchemaWriteContract|ZeroHardcodeCompliance|CI03ShadowFixtures)$`,
	},
}

type goTestJSONEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

var domainProofDirs = []string{"internal/ilb", "internal/bootstrap", "tests"}

func hasAnyDomainProofDir(root string) bool {
	for _, rel := range domainProofDirs {
		if isDirPath(filepath.Join(root, rel)) {
			return true
		}
	}
	return false
}

func checkDomainProof(root string, env []string, stdout, stderr io.Writer) error {
	var missing []string
	for _, rel := range domainProofDirs {
		if !isDirPath(filepath.Join(root, rel)) {
			missing = append(missing, rel)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("required domain proof directories are missing: %s", strings.Join(missing, ", "))
	}
	return runDomainProofSpecs(root, env, domainProofSpecs, stdout, stderr)
}

func runDomainProofSpecs(root string, env []string, specs []domainProofSpec, stdout, stderr io.Writer) error {
	cgoEnv := append(append([]string{}, env...), "CGO_ENABLED=1")
	for _, spec := range specs {
		matcher, err := regexp.Compile(spec.pattern)
		if err != nil {
			return fmt.Errorf("domain proof (%s) has invalid pattern %q: %w", spec.label, spec.pattern, err)
		}
		cmd := exec.CommandContext(context.Background(), "go", "test", "-json", "-race", "-count=1", spec.pkg, "-run", spec.pattern) //nolint:gosec // internal developer tool invokes controlled subprocess
		cmd.Dir = root
		cmd.Env = cgoEnv
		var cmdOut, cmdErr bytes.Buffer
		cmd.Stdout = &cmdOut
		cmd.Stderr = &cmdErr
		if err := cmd.Run(); err != nil {
			writeDomainProofFailureOutput(stderr, cmdOut.Bytes(), cmdErr.Bytes())
			return fmt.Errorf("domain proof (%s) failed: %w", spec.label, err)
		}
		if err := verifyDomainProofJSON(spec.label, matcher, cmdOut.Bytes()); err != nil {
			writeDomainProofFailureOutput(stderr, cmdOut.Bytes(), cmdErr.Bytes())
			return err
		}
		_, _ = fmt.Fprintf(stdout, "PASS: domain-proof (%s)\n", spec.label)
	}
	_, _ = fmt.Fprintln(stdout, "PASS: domain-proof")
	return nil
}

func verifyDomainProofJSON(label string, matcher *regexp.Regexp, raw []byte) error {
	events, err := parseGoTestJSONStream(label, raw)
	if err != nil {
		return err
	}
	return evaluateDomainProofEvents(label, matcher, events)
}

func parseGoTestJSONStream(label string, raw []byte) ([]goTestJSONEvent, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: empty output", label)
	}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var events []goTestJSONEvent
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: blank line", label)
		}
		var ev goTestJSONEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: %w", label, err)
		}
		if ev.Action == "" {
			return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: missing action", label)
		}
		events = append(events, ev)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: %w", label, err)
	}
	if len(events) == 0 {
		return nil, fmt.Errorf("domain proof (%s) emitted malformed event stream: zero events", label)
	}
	return events, nil
}

func evaluateDomainProofEvents(label string, matcher *regexp.Regexp, events []goTestJSONEvent) error {
	var (
		matchedPasses int
		skipped       []string
		failed        []string
	)
	for _, ev := range events {
		target := ev.Test
		if target == "" {
			target = "package " + ev.Package
		}
		switch ev.Action {
		case "skip":
			skipped = append(skipped, target)
		case "fail":
			failed = append(failed, target)
		case "pass":
			if ev.Test != "" && matcher.MatchString(ev.Test) {
				matchedPasses++
			}
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("domain proof (%s) failed (%s)", label, strings.Join(failed, ", "))
	}
	if len(skipped) > 0 {
		return fmt.Errorf("domain proof (%s) had skipped tests (skipped=0 required: %s)", label, strings.Join(skipped, ", "))
	}
	if matchedPasses == 0 {
		return fmt.Errorf("domain proof (%s) matched zero tests (no matching test-level pass)", label)
	}
	return nil
}

func writeDomainProofFailureOutput(stderr io.Writer, stdoutBytes, stderrBytes []byte) {
	if len(stdoutBytes) > 0 {
		_, _ = stderr.Write(stdoutBytes)
	}
	if len(stderrBytes) > 0 {
		_, _ = stderr.Write(stderrBytes)
	}
}
