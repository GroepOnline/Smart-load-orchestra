// Package bootstrap imports the workflow-routing and capacity-policy source
// inventory into Layer-1 domain
// entities (Rule, Pool, System) and validates Class-C bootstrap configs
// against the 20 Draft 2020-12 JSON schemas.
//
// All mapping values are data: the caller supplies the source documents plus a
// MappingConfig, so no provider name, profile default, timer or threshold is
// hardcoded in this package. Output is deterministic: entity ids are derived
// from natural keys and source timestamps, never from wall-clock time or
// random entropy.
package bootstrap

import (
	"fmt"
	"strings"
)

// ImportError reports one rejected import input with the file, JSON path and
// field that failed, so operators can fix the source data directly.
type ImportError struct {
	File  string // source document name, e.g. "workflow-routing.json"
	Path  string // JSON path inside the document, e.g. "routes[3]"
	Field string // offending field; empty when the whole object failed
	Issue string
}

func (e *ImportError) Error() string {
	loc := strings.TrimSuffix(e.Path, ".")
	if e.Field != "" {
		switch {
		case loc == "":
			loc = e.Field
		case strings.HasPrefix(e.Field, "["):
			loc += e.Field
		default:
			loc += "." + e.Field
		}
	}
	switch {
	case e.File != "" && loc != "":
		return fmt.Sprintf("bootstrap import: %s: %s: %s", e.File, loc, e.Issue)
	case e.File != "":
		return fmt.Sprintf("bootstrap import: %s: %s", e.File, e.Issue)
	case loc != "":
		return fmt.Sprintf("bootstrap import: %s: %s", loc, e.Issue)
	default:
		return fmt.Sprintf("bootstrap import: %s", e.Issue)
	}
}

// importErr builds an *ImportError with a formatted issue message.
func importErr(file, path, field, format string, args ...any) *ImportError {
	return &ImportError{File: file, Path: path, Field: field, Issue: fmt.Sprintf(format, args...)}
}
