package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func run(args []string) error {
	flags := flag.NewFlagSet("chef-server", flag.ContinueOnError)
	planes := flags.String("planes", "control,node,telemetry", "comma-separated planes")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	return domain.ValidatePlanes(strings.Split(*planes, ","))
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
