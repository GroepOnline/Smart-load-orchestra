package onboard

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"
)

type linePrompter struct {
	scanner *bufio.Scanner
	out     io.Writer
}

func newLinePrompter(stdin io.Reader, out io.Writer) *linePrompter {
	return &linePrompter{
		scanner: bufio.NewScanner(stdin),
		out:     out,
	}
}

func canPrompt(stdin io.Reader, nonInteractive bool) bool {
	if nonInteractive || stdin == nil {
		return false
	}
	if f, ok := stdin.(*os.File); ok {
		info, err := f.Stat()
		if err != nil {
			return false
		}
		return (info.Mode() & os.ModeCharDevice) != 0
	}
	return true
}

func (p *linePrompter) readLine(label string) string {
	_, _ = fmt.Fprint(p.out, label)
	if !p.scanner.Scan() {
		return ""
	}
	return strings.TrimSpace(p.scanner.Text())
}

func (p *linePrompter) readWithDefault(label, defaultVal string) string {
	ans := p.readLine(fmt.Sprintf("%s [%s]: ", label, defaultVal))
	if ans == "" {
		return defaultVal
	}
	return ans
}

func promptGithubCIInputs(stdin io.Reader, stderr io.Writer, o *githubCIOptions) {
	if !canPrompt(stdin, o.nonInteractive) {
		return
	}
	prompted := false
	p := newLinePrompter(stdin, stderr)
	if strings.TrimSpace(o.repo) == "" {
		o.repo = p.readLine("GitHub repository (owner/repo): ")
		prompted = true
	}
	if len(splitLabelsCSV(o.labelsCSV)) == 0 {
		o.labelsCSV = p.readLine("Runner labels (comma-separated, e.g. self-hosted,linux): ")
		prompted = true
	}
	if prompted && !o.hasWebhookSecretFile {
		o.webhookSecretFile = p.readWithDefault("Webhook secret file", o.webhookSecretFile)
	}
}

func promptFirstJobInputs(stdin io.Reader, stderr io.Writer, o *firstJobOptions, status Status) {
	if !canPrompt(stdin, o.nonInteractive) {
		return
	}
	needPool := strings.TrimSpace(o.poolID) == "" && status.DefaultPoolID == ""
	needProfile := strings.TrimSpace(o.profileID) == "" && status.DefaultProfileID == ""
	if !needPool && !needProfile {
		return
	}
	p := newLinePrompter(stdin, stderr)
	if needPool {
		o.poolID = p.readLine("Pool ID (polp_...): ")
	}
	if needProfile {
		o.profileID = p.readLine("Execution profile ID (prf_...): ")
	}
}
