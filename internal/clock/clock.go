// Package clock provides the production wall-clock implementation for Clock ports.
package clock

import "time"

// System implements a wall-clock port returning local time.
type System struct{}

// Now returns the current local time from the host wall clock.
func (System) Now() time.Time {
	return time.Now() //nolint:forbidigo // production system clock implementation
}

// UTC implements a wall-clock port returning UTC time.
type UTC struct{}

// Now returns the current UTC time from the host wall clock.
func (UTC) Now() time.Time {
	return time.Now().UTC() //nolint:forbidigo // production UTC system clock implementation
}

// Now returns the current local time via System.
func Now() time.Time {
	return System{}.Now()
}

// NowUTC returns the current UTC time via UTC.
func NowUTC() time.Time {
	return UTC{}.Now()
}
