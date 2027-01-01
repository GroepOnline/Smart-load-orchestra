package redisstore

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
)

// MaxDurationMillis is the largest whole millisecond interval representable by time.Duration.
const MaxDurationMillis int64 = math.MaxInt64 / int64(time.Millisecond)

// ValidateStreamToken rejects empty Valkey stream group/consumer tokens,
// surrounding whitespace, and any whitespace or control characters.
func ValidateStreamToken(name, val string) error {
	if val == "" || strings.TrimSpace(val) != val {
		return fmt.Errorf("%s must be non-empty without surrounding whitespace", name)
	}
	for _, r := range val {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s contains invalid whitespace or control character", name)
		}
	}
	return nil
}

// ValidateDurationMillisBounds checks that every millisecond duration fits
// within time.Duration (i.e. does not exceed MaxDurationMillis).
func ValidateDurationMillisBounds(values ...int64) error {
	for _, v := range values {
		if v > MaxDurationMillis {
			return fmt.Errorf("millisecond durations must not exceed %d", MaxDurationMillis)
		}
	}
	return nil
}
