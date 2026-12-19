package main

import (
	"flag"
	"fmt"
	"io"
	"os"
)

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: subcommand required")
		return 2
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "init":
		return runInit(rest, stdout, stderr)
	case "paths":
		return runPaths(rest, stdout, stderr)
	case "add-change":
		return runAddChange(rest, stdout, stderr)
	case "add-learning":
		return runAddLearning(rest, stdout, stderr)
	case "prune":
		return runPrune(rest, stdout, stderr)
	case "lint":
		return runLint(rest, stdout, stderr)
	case "ops":
		return runOps(rest, stdout, stderr)
	case "ops-show":
		return runOpsShow(rest, stdout, stderr)
	case "external-flush":
		return runExternalFlush(rest, stdout, stderr)
	case "external-status":
		return runExternalStatus(rest, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: unknown subcommand %q\n", sub)
		return 2
	}
}

func runLockedLayers(layerArg string, stderr io.Writer, fn func(layer string) int) int {
	layers := validLayers
	if layerArg != "all" {
		layers = []string{layerArg}
	}
	for _, layer := range layers {
		md, err := layerMDDir(layer)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		if code := withLockedDir(md, func() int { return fn(layer) }); code != 0 {
			return code
		}
	}
	return 0
}

func runInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "all", "layer (repo|org|all)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return runLockedLayers(*layer, stderr, func(l string) int { return cmdInit(l, stdout, stderr) })
}

func runPaths(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("paths", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdPaths(*asJSON, stdout)
}

func runAddChange(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("add-change", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "repo", "layer (repo|org)")
	summary := fs.String("summary", "", "summary")
	why := fs.String("why", "", "why")
	evidence := fs.String("evidence", "", "evidence")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return runLockedLayers(*layer, stderr, func(l string) int {
		return cmdAddChange(l, *summary, *why, *evidence, stdout, stderr)
	})
}

func runAddLearning(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("add-learning", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "repo", "layer (repo|org)")
	insight := fs.String("insight", "", "insight")
	confidence := fs.String("confidence", "", "confidence (high|medium|low)")
	source := fs.String("source", "", "source")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *confidence != "high" && *confidence != "medium" && *confidence != "low" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --confidence must be high, medium, or low")
		return 2
	}
	return runLockedLayers(*layer, stderr, func(l string) int {
		return cmdAddLearning(l, *insight, *confidence, *source, stdout, stderr)
	})
}

func runPrune(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("prune", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "repo", "layer (repo|org)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return runLockedLayers(*layer, stderr, func(l string) int { return cmdPrune(l, stdout, stderr) })
}

func runLint(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "all", "layer (repo|org|all)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdLint(*layer, stdout)
}

func runOps(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ops", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var a opsArgs
	fs.StringVar(&a.layer, "layer", "all", "layer (repo|org|all)")
	fs.StringVar(&a.event, "event", "", "event")
	fs.StringVar(&a.summary, "summary", "", "summary")
	fs.StringVar(&a.session, "session", "", "session")
	fs.StringVar(&a.reason, "reason", "", "reason")
	fs.StringVar(&a.agentPlatform, "agent-platform", "", "agent platform")
	fs.BoolVar(&a.deferExternal, "defer-external", false, "defer external webhook flush")
	fs.BoolVar(&a.quiet, "quiet", false, "quiet output")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdOps(a, stdout, stderr)
}

func runOpsShow(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ops-show", flag.ContinueOnError)
	fs.SetOutput(stderr)
	layer := fs.String("layer", "repo", "layer (repo|org)")
	tail := fs.Int("tail", 20, "last N lines")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdOpsShow(*layer, *tail, stdout, stderr)
}

func runExternalFlush(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("external-flush", flag.ContinueOnError)
	fs.SetOutput(stderr)
	limit := fs.Int("limit", externalFlushBatch, "max events to flush")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdExternalFlush(*limit, *asJSON, stdout, stderr)
}

func runExternalStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("external-status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return cmdExternalStatus(*asJSON, stdout)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
