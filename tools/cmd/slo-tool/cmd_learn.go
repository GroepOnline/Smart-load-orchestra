package main

import (
	"context"
	"fmt"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/learnlog"
)

func runLearn(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		_, _ = fmt.Fprintln(stdout, "Usage: slo-tool learn <init|paths|add-change|add-learning|prune|lint|ops|ops-show|external-flush|external-status> [flags]")
		if len(args) == 0 {
			return 2
		}
		return 0
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "init":
		return runLearnInit(rest, stdout, stderr)
	case "paths":
		return runLearnPaths(rest, stdout, stderr)
	case "add-change":
		return runLearnAddChange(rest, stdout, stderr)
	case "add-learning":
		return runLearnAddLearning(rest, stdout, stderr)
	case "prune":
		return runLearnPrune(rest, stdout, stderr)
	case "lint":
		return runLearnLint(rest, stdout, stderr)
	case "ops":
		return runLearnOps(rest, stdout, stderr)
	case "ops-show":
		return runLearnOpsShow(rest, stdout, stderr)
	case "external-flush":
		return runLearnExternalFlush(rest, stdout, stderr)
	case "external-status":
		return runLearnExternalStatus(rest, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "slo-tool learn: unknown subcommand %q\n", sub)
		return 2
	}
}

func runLearnInit(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn init", stderr)
	layer := fs.String("layer", "all", "Layer (repo, org, all)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunInit(*layer, stdout, stderr)
}

func runLearnPaths(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn paths", stderr)
	asJSON := fs.Bool("json", false, "Print JSON")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunPaths(*asJSON, stdout, stderr)
}

func runLearnAddChange(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn add-change", stderr)
	layer := fs.String("layer", "repo", "Layer (repo, org)")
	summary := fs.String("summary", "", "Change summary")
	why := fs.String("why", "", "Why the change was made")
	evidence := fs.String("evidence", "", "Concrete evidence")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunAddChange(*layer, *summary, *why, *evidence, stdout, stderr)
}

func runLearnAddLearning(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn add-learning", stderr)
	layer := fs.String("layer", "repo", "Layer (repo, org)")
	insight := fs.String("insight", "", "Learning insight")
	confidence := fs.String("confidence", "", "Confidence (high, medium, low)")
	source := fs.String("source", "", "Concrete evidence source")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunAddLearning(*layer, *insight, *confidence, *source, stdout, stderr)
}

func runLearnPrune(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn prune", stderr)
	layer := fs.String("layer", "repo", "Layer (repo, org)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunPrune(*layer, stdout, stderr)
}

func runLearnLint(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn lint", stderr)
	layer := fs.String("layer", "all", "Layer (repo, org, all)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunLint(*layer, stdout, stderr)
}

func runLearnOps(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn ops", stderr)
	layer := fs.String("layer", "all", "Layer (repo, org, all)")
	event := fs.String("event", "", "Event name")
	summary := fs.String("summary", "", "Event summary")
	session := fs.String("session", "", "Session identifier")
	reason := fs.String("reason", "", "Reason")
	platform := fs.String("agent-platform", "", "Agent platform override")
	deferExt := fs.Bool("defer-external", false, "Enqueue webhook without network flush")
	quiet := fs.Bool("quiet", false, "Suppress stdout")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunOps(context.Background(), learnlog.OpsOptions{
		Layer:         *layer,
		Event:         *event,
		Summary:       *summary,
		Session:       *session,
		Reason:        *reason,
		AgentPlatform: *platform,
		DeferExternal: *deferExt,
		Quiet:         *quiet,
	}, stdout, stderr)
}

func runLearnOpsShow(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn ops-show", stderr)
	layer := fs.String("layer", "repo", "Layer (repo, org)")
	tail := fs.Int("tail", 20, "Number of lines to print")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunOpsShow(*layer, *tail, stdout, stderr)
}

func runLearnExternalFlush(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn external-flush", stderr)
	limit := fs.Int("limit", learnlog.ExternalFlushBatch, "Maximum events to flush")
	asJSON := fs.Bool("json", false, "Print JSON")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunExternalFlush(context.Background(), *limit, *asJSON, stdout, stderr)
}

func runLearnExternalStatus(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("learn external-status", stderr)
	asJSON := fs.Bool("json", false, "Print JSON")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return learnlog.RunExternalStatus(*asJSON, stdout)
}
