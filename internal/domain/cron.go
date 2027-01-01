package domain

import (
	"fmt"
	"math/bits"
	"strings"
	"time"
	"unicode"
)

// CronSpec is a parsed standard 5-field cron expression:
// minute (0-59), hour (0-23), day-of-month (1-31), month (1-12), day-of-week (0-6, 7=0).
type CronSpec struct {
	minutes    uint64
	hours      uint32
	dom        uint32
	months     uint16
	dow        uint8
	domWild    bool
	dowWild    bool
	expression string
}

// ParseCron parses a standard 5-field cron expression.
func ParseCron(expr string) (CronSpec, error) {
	trimmed := strings.TrimSpace(expr)
	fields, count := splitFiveFields(trimmed)
	if count != 5 {
		return CronSpec{}, fmt.Errorf("%w: cron_expression must have exactly 5 fields, got %d", ErrValidation, count)
	}
	mins, _, err := parseCronField(fields[0], 0, 59, false)
	if err != nil {
		return CronSpec{}, fmt.Errorf("%w: cron minute field %q: %w", ErrValidation, fields[0], err)
	}
	hrs, _, err := parseCronField(fields[1], 0, 23, false)
	if err != nil {
		return CronSpec{}, fmt.Errorf("%w: cron hour field %q: %w", ErrValidation, fields[1], err)
	}
	dom, domWild, err := parseCronField(fields[2], 1, 31, false)
	if err != nil {
		return CronSpec{}, fmt.Errorf("%w: cron day-of-month field %q: %w", ErrValidation, fields[2], err)
	}
	mon, _, err := parseCronField(fields[3], 1, 12, false)
	if err != nil {
		return CronSpec{}, fmt.Errorf("%w: cron month field %q: %w", ErrValidation, fields[3], err)
	}
	dow, dowWild, err := parseCronField(fields[4], 0, 7, true)
	if err != nil {
		return CronSpec{}, fmt.Errorf("%w: cron day-of-week field %q: %w", ErrValidation, fields[4], err)
	}
	return CronSpec{
		minutes:    mins,
		hours:      uint32(hrs), //nolint:gosec // cron bitmask fits within target unsigned width
		dom:        uint32(dom), //nolint:gosec // cron bitmask fits within target unsigned width
		months:     uint16(mon), //nolint:gosec // cron bitmask fits within target unsigned width
		dow:        uint8(dow),  //nolint:gosec // cron bitmask fits within target unsigned width
		domWild:    domWild,
		dowWild:    dowWild,
		expression: trimmed,
	}, nil
}

func isCronSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func splitFiveFields(s string) ([5]string, int) {
	var fields [5]string
	n := len(s)
	i := 0
	count := 0
	for i < n {
		if s[i] >= 0x80 {
			return splitFiveFieldsUnicode(s)
		}
		for i < n && isCronSpace(s[i]) {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && s[i] < 0x80 && !isCronSpace(s[i]) {
			i++
		}
		if i < n && s[i] >= 0x80 {
			return splitFiveFieldsUnicode(s)
		}
		if count < 5 {
			fields[count] = s[start:i]
		}
		count++
	}
	return fields, count
}

func splitFiveFieldsUnicode(s string) ([5]string, int) {
	var fields [5]string
	parts := strings.FieldsFunc(s, unicode.IsSpace)
	copy(fields[:], parts)
	return fields, len(parts)
}

func parseCronField(field string, minVal, maxVal int, foldSevenToZero bool) (uint64, bool, error) {
	if field == "" {
		return 0, false, fmt.Errorf("empty field")
	}
	if field == "*" {
		return cronRangeMask(minVal, maxVal, 1, foldSevenToZero), true, nil
	}
	var mask uint64
	parts := strings.SplitSeq(field, ",")
	for part := range parts {
		if part == "" {
			return 0, false, fmt.Errorf("empty list element")
		}
		partMask, err := parseCronPart(part, minVal, maxVal, foldSevenToZero)
		if err != nil {
			return 0, false, err
		}
		mask |= partMask
	}
	if mask == 0 {
		return 0, false, fmt.Errorf("field matches no values")
	}
	return mask, strings.HasPrefix(field, "*"), nil
}

func parseCronPart(part string, minVal, maxVal int, foldSevenToZero bool) (uint64, error) {
	base, stepStr, hasStep := strings.Cut(part, "/")
	step, err := parseCronStep(stepStr, hasStep)
	if err != nil {
		return 0, err
	}
	upper := maxVal
	if foldSevenToZero {
		upper = 6
	}
	if base == "*" {
		return cronRangeMask(minVal, upper, step, foldSevenToZero), nil
	}
	if mask, ok, err := parseCronRange(base, minVal, maxVal, step, foldSevenToZero); ok || err != nil {
		return mask, err
	}
	val, err := parseCronNumber(base, minVal, maxVal)
	if err != nil {
		return 0, err
	}
	if hasStep {
		return cronRangeMask(val, upper, step, foldSevenToZero), nil
	}
	if foldSevenToZero && val == 7 {
		val = 0
	}
	return uint64(1) << uint(val), nil
}

func parseCronStep(stepStr string, hasStep bool) (int, error) {
	if !hasStep {
		return 1, nil
	}
	if stepStr == "" {
		return 0, fmt.Errorf("empty step")
	}
	s, ok := parsePositiveASCIIInt(stepStr)
	if !ok || s <= 0 {
		return 0, fmt.Errorf("invalid step %q", stepStr)
	}
	return s, nil
}

func parsePositiveASCIIInt(raw string) (int, bool) {
	if raw == "" || len(raw) > 9 {
		return 0, false
	}
	val := 0
	for i := range len(raw) {
		c := raw[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		val = val*10 + int(c-'0')
	}
	return val, true
}

func parseCronRange(base string, minVal, maxVal, step int, foldSevenToZero bool) (uint64, bool, error) {
	startStr, endStr, hasDash := strings.Cut(base, "-")
	if !hasDash {
		return 0, false, nil
	}
	start, err := parseCronNumber(startStr, minVal, maxVal)
	if err != nil {
		return 0, true, err
	}
	end, err := parseCronNumber(endStr, minVal, maxVal)
	if err != nil {
		return 0, true, err
	}
	if start > end {
		return 0, true, fmt.Errorf("range start %d exceeds end %d", start, end)
	}
	return cronRangeMask(start, end, step, foldSevenToZero), true, nil
}

func parseCronNumber(raw string, minVal, maxVal int) (int, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty number")
	}
	val := 0
	for i := range len(raw) {
		c := raw[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("non-numeric token %q", raw)
		}
		val = val*10 + int(c-'0')
		if val > maxVal {
			return 0, fmt.Errorf("value %q out of range [%d,%d]", raw, minVal, maxVal)
		}
	}
	if val < minVal {
		return 0, fmt.Errorf("value %q out of range [%d,%d]", raw, minVal, maxVal)
	}
	return val, nil
}

func cronRangeMask(start, end, step int, foldSevenToZero bool) uint64 {
	var mask uint64
	for v := start; v <= end; v += step {
		bit := v
		if foldSevenToZero && bit == 7 {
			bit = 0
		}
		mask |= uint64(1) << uint(bit)
	}
	return mask
}

func (c CronSpec) matchesDay(day int, weekday time.Weekday) bool {
	domHit := (c.dom & (uint32(1) << uint(day))) != 0
	dowHit := (c.dow & (uint8(1) << uint(weekday))) != 0
	if !c.domWild && !c.dowWild {
		return domHit || dowHit
	}
	return domHit && dowHit
}

func (c CronSpec) matchesMonth(month time.Month) bool {
	return (c.months & (uint16(1) << uint(month))) != 0
}

func (c CronSpec) matchesHour(hour int) bool {
	return (c.hours & (uint32(1) << uint(hour))) != 0
}

func (c CronSpec) matchesMinute(minute int) bool {
	return (c.minutes & (uint64(1) << uint(minute))) != 0
}

// Next returns the earliest UTC instant strictly after `after` that matches the
// cron expression in the given IANA timezone. It handles DST transitions cleanly
// by jumping only within constant-offset ZoneBounds windows and clamping to
// transition boundaries so folds and gaps are never skipped.
func (c CronSpec) Next(after time.Time, loc *time.Location) (time.Time, error) {
	if loc == nil {
		loc = time.UTC
	}
	// Start at the next whole UTC minute strictly after `after`.
	curUTC := after.UTC().Truncate(time.Minute).Add(time.Minute)
	// Bound search to 5 years (covers leap years like Feb 29).
	limitUTC := curUTC.AddDate(5, 0, 0)
	if loc == time.UTC {
		return c.nextUTC(curUTC, limitUTC)
	}
	return c.nextInLocation(curUTC, limitUTC, loc)
}

func (c CronSpec) nextUTC(curUTC, limitUTC time.Time) (time.Time, error) {
	firstMin := bits.TrailingZeros64(c.minutes)
	firstHour := bits.TrailingZeros32(c.hours)
	for curUTC.Before(limitUTC) {
		year, month, day := curUTC.Date()
		if !c.matchesMonth(month) {
			curUTC = c.nextMatchingMonthStart(year, month, time.UTC)
			continue
		}
		if !c.matchesDay(day, curUTC.Weekday()) {
			curUTC = time.Date(year, month, day+1, firstHour, firstMin, 0, 0, time.UTC)
			continue
		}
		hour, minute := curUTC.Hour(), curUTC.Minute()
		if !c.matchesHour(hour) {
			curUTC = c.advanceHourUTC(curUTC, hour, minute, firstMin)
			continue
		}
		if !c.matchesMinute(minute) {
			curUTC = c.advanceMinuteUTC(curUTC, minute)
			continue
		}
		return curUTC, nil
	}
	return time.Time{}, fmt.Errorf("%w: cron_expression %q has no fire time within 5 years", ErrValidation, c.expression)
}

func (c CronSpec) nextInLocation(curUTC, limitUTC time.Time, loc *time.Location) (time.Time, error) {
	firstMin := bits.TrailingZeros64(c.minutes)
	for curUTC.Before(limitUTC) {
		local := curUTC.In(loc)
		year, month, day := local.Date()
		if !c.matchesMonth(month) {
			nextMonth := c.nextMatchingMonthStart(year, month, loc)
			curUTC = advancePast(curUTC, nextMonth.UTC())
			continue
		}
		if !c.matchesDay(day, local.Weekday()) {
			nextDay := time.Date(year, month, day+1, 0, 0, 0, 0, loc)
			curUTC = advancePast(curUTC, nextDay.UTC())
			continue
		}
		hour, minute := local.Hour(), local.Minute()
		if !c.matchesHour(hour) {
			_, zoneEnd := local.ZoneBounds()
			candidate := c.advanceHourUTC(curUTC, hour, minute, firstMin)
			curUTC = clampToZoneBound(curUTC, candidate, zoneEnd)
			continue
		}
		if !c.matchesMinute(minute) {
			_, zoneEnd := local.ZoneBounds()
			candidate := c.advanceMinuteUTC(curUTC, minute)
			curUTC = clampToZoneBound(curUTC, candidate, zoneEnd)
			continue
		}
		return curUTC, nil
	}
	return time.Time{}, fmt.Errorf("%w: cron_expression %q has no fire time within 5 years", ErrValidation, c.expression)
}

func (c CronSpec) nextMatchingMonthStart(year int, month time.Month, loc *time.Location) time.Time {
	rem := c.months >> uint(month+1)
	if rem != 0 {
		targetMonth := month + 1 + time.Month(bits.TrailingZeros16(rem))
		return time.Date(year, targetMonth, 1, 0, 0, 0, 0, loc)
	}
	firstMonth := time.Month(bits.TrailingZeros16(c.months))
	return time.Date(year+1, firstMonth, 1, 0, 0, 0, 0, loc)
}

func (c CronSpec) advanceHourUTC(curUTC time.Time, hour, minute, firstMin int) time.Time {
	rem := c.hours >> uint(hour+1)
	if rem != 0 {
		deltaHours := 1 + bits.TrailingZeros32(rem)
		deltaMin := deltaHours*60 - minute + firstMin
		return curUTC.Add(time.Duration(deltaMin) * time.Minute)
	}
	// No remaining matching hour today: advance to midnight of next day.
	deltaMin := (24-hour)*60 - minute
	return curUTC.Add(time.Duration(deltaMin) * time.Minute)
}

func (c CronSpec) advanceMinuteUTC(curUTC time.Time, minute int) time.Time {
	rem := c.minutes >> uint(minute+1)
	if rem != 0 {
		deltaMin := 1 + bits.TrailingZeros64(rem)
		return curUTC.Add(time.Duration(deltaMin) * time.Minute)
	}
	// No remaining matching minute in this hour: advance to top of next hour.
	return curUTC.Add(time.Duration(60-minute) * time.Minute)
}

func clampToZoneBound(curUTC, candidateUTC, zoneEnd time.Time) time.Time {
	if zoneEnd.IsZero() || candidateUTC.Before(zoneEnd) {
		return candidateUTC
	}
	bound := zoneEnd.UTC()
	if bound.After(curUTC) {
		return bound
	}
	return curUTC.Add(time.Minute)
}

func advancePast(curUTC, candidateUTC time.Time) time.Time {
	if candidateUTC.After(curUTC) {
		return candidateUTC
	}
	return curUTC.Add(time.Minute)
}

// Between returns up to max UTC fire instants in the inclusive-exclusive range
// [start, end) (actually [start, end] inclusive of start and end if matching).
// If more than max instants match, it returns ErrValidation.
func (c CronSpec) Between(start, end time.Time, loc *time.Location, maxFires int) ([]time.Time, error) {
	if maxFires < 1 {
		return nil, fmt.Errorf("%w: backfill max fires must be positive", ErrValidation)
	}
	startUTC := start.UTC()
	endUTC := end.UTC()
	if !endUTC.After(startUTC) {
		return nil, fmt.Errorf("%w: backfill end_at must be after start_at", ErrValidation)
	}
	cursor := startUTC.Add(-time.Nanosecond)
	out := make([]time.Time, 0)
	for {
		next, err := c.Next(cursor, loc)
		if err != nil {
			return nil, err
		}
		if next.After(endUTC) {
			break
		}
		if len(out) >= maxFires {
			return nil, fmt.Errorf("%w: backfill range produces more than %d fires", ErrValidation, maxFires)
		}
		out = append(out, next)
		cursor = next
	}
	return out, nil
}
