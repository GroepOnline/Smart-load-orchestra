package main

import (
	"math"
	"strconv"
	"testing"
	"time"
)

func TestEnvMillisBounds(t *testing.T) {
	const largest = math.MaxInt64 / int64(time.Millisecond)
	for _, ms := range []int64{0, 1, largest} {
		t.Setenv("RELAY_TEST_MILLIS", strconv.FormatInt(ms, 10))
		got, err := envMillis("RELAY_TEST_MILLIS")
		if err != nil || got.Milliseconds() != ms {
			t.Errorf("envMillis(%d) = %v, %v", ms, got, err)
		}
	}
	t.Setenv("RELAY_TEST_MILLIS", strconv.FormatInt(largest+1, 10))
	if _, err := envMillis("RELAY_TEST_MILLIS"); err == nil {
		t.Error("unrepresentable interval accepted")
	}
}
