package main

import (
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/cloudchrome"
)

func runCloudChrome(args []string, stdout, stderr io.Writer) int {
	return cloudchrome.Run(cloudchrome.ConfigFromEnv(), args, stdout, stderr)
}
