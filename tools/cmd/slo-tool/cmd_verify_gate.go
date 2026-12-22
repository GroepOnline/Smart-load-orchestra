package main

import (
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/verifygate"
)

func runVerifyGate(args []string, stdout, stderr io.Writer) int {
	return verifygate.Run(args, stdout, stderr)
}
