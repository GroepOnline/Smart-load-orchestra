package systemaction

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/spf13/pflag"
)

// MaxReasonLen is the maximum allowed rune length for a system action reason.
const MaxReasonLen = 512

// Flags holds optional system action flags bound to a FlagSet.
type Flags struct {
	fs              *pflag.FlagSet
	reason          *string
	deadlineSeconds *int64
	force           *bool
}

// Register binds optional pause/drain action flags onto fs.
func Register(fs *pflag.FlagSet, action string) Flags {
	f := Flags{fs: fs}
	if action == "pause" || action == "drain" {
		f.reason = fs.String("reason", "", "optional maintenance reason (max 512 characters)")
	}
	if action == "drain" {
		f.deadlineSeconds = fs.Int64("deadline-seconds", 0, "optional drain deadline in seconds (0 for immediate expiry)")
		f.force = fs.Bool("force", false, "force immediate drain")
	}
	return f
}

// BuildBody validates parsed flags and encodes the optional JSON request body.
// It returns nil when no optional action fields are set.
func (f Flags) BuildBody() ([]byte, error) {
	payload := map[string]any{}
	if f.reason != nil {
		trimmed := strings.TrimSpace(*f.reason)
		if utf8.RuneCountInString(trimmed) > MaxReasonLen {
			return nil, fmt.Errorf("--reason must be at most %d characters", MaxReasonLen)
		}
		if trimmed != "" {
			payload["reason"] = trimmed
		}
	}
	if f.deadlineSeconds != nil && f.fs.Changed("deadline-seconds") {
		if *f.deadlineSeconds < 0 {
			return nil, fmt.Errorf("--deadline-seconds must be >= 0")
		}
		payload["deadline_seconds"] = *f.deadlineSeconds
	}
	if f.force != nil && f.fs.Changed("force") {
		payload["force"] = *f.force
	}
	if len(payload) == 0 {
		return nil, nil
	}
	return json.Marshal(payload)
}
