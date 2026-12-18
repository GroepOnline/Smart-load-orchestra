package main

import (
	"fmt"

	"github.com/spf13/pflag"
)

type subcommandUsage struct {
	Name string
	Desc string
}

type usageSpec struct {
	UsageLines  []string
	Subcommands []subcommandUsage
}

func setFlagUsage(fs *pflag.FlagSet, spec usageSpec) {
	fs.Usage = func() {
		writeFlagUsage(fs, spec)
	}
}

func writeFlagUsage(fs *pflag.FlagSet, spec usageSpec) {
	w := fs.Output()
	_, _ = fmt.Fprintln(w, "Usage:")
	for _, line := range spec.UsageLines {
		_, _ = fmt.Fprintf(w, "  %s\n", line)
	}
	if len(spec.Subcommands) > 0 {
		_, _ = fmt.Fprintln(w, "\nSubcommands:")
		for _, sc := range spec.Subcommands {
			_, _ = fmt.Fprintf(w, "  %-8s %s\n", sc.Name, sc.Desc)
		}
	}
	if fs.HasAvailableFlags() {
		_, _ = fmt.Fprintln(w, "\nFlags:")
		fs.PrintDefaults()
	}
}
