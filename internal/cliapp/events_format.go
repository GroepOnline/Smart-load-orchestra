package cliapp

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
)

const (
	streamColCreatedAtWidth  = 30
	streamColIDWidth         = 30
	streamColTypeWidth       = 24
	streamColProvenanceWidth = 10
	streamColShardWidth      = 5
)

func writeEventsTable(w io.Writer, items []telemetryEvent) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if err := writeEventTableHeader(tw); err != nil {
		return err
	}
	for _, ev := range items {
		if err := writeEventTableRow(tw, ev); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeEventTableHeader(w io.Writer) error {
	_, err := fmt.Fprintln(w, "CREATED_AT\tID\tTYPE\tPROVENANCE\tSHARD\tJOB_ID")
	return err
}

func writeEventTableRow(w io.Writer, ev telemetryEvent) error {
	_, err := fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%s\n", ev.CreatedAt, ev.ID, ev.Type, displayEventProvenance(ev), ev.Shard, displayEventJobID(ev))
	return err
}

func writeStreamEventHeader(w io.Writer) error {
	_, err := fmt.Fprintf(
		w,
		"%-*s  %-*s  %-*s  %-*s  %-*s  %s\n",
		streamColCreatedAtWidth, "CREATED_AT",
		streamColIDWidth, "ID",
		streamColTypeWidth, "TYPE",
		streamColProvenanceWidth, "PROVENANCE",
		streamColShardWidth, "SHARD",
		"JOB_ID",
	)
	return err
}

func writeStreamEventRow(w io.Writer, ev telemetryEvent) error {
	_, err := fmt.Fprintf(
		w,
		"%-*s  %-*s  %-*s  %-*s  %-*d  %s\n",
		streamColCreatedAtWidth, ev.CreatedAt,
		streamColIDWidth, ev.ID,
		streamColTypeWidth, ev.Type,
		streamColProvenanceWidth, displayEventProvenance(ev),
		streamColShardWidth, ev.Shard,
		displayEventJobID(ev),
	)
	return err
}

func displayEventProvenance(ev telemetryEvent) string {
	if p := strings.TrimSpace(ev.Provenance); p != "" {
		return p
	}
	return "-"
}

func displayEventJobID(ev telemetryEvent) string {
	if jobID := eventJobID(ev); jobID != "" {
		return jobID
	}
	return "-"
}

func writeEventsCursorHint(stderr io.Writer, nextCursor string) {
	if stderr == nil || nextCursor == "" {
		return
	}
	_, _ = fmt.Fprintf(stderr, "more events available; continue with --cursor %s\n", redactCredential(nextCursor))
}

func writeFollowReconnectNotice(stderr io.Writer, attempt, maxRetries int, delay time.Duration, cursor string, err error) {
	if stderr == nil {
		return
	}
	reason := "stream closed"
	if err != nil {
		reason = strings.TrimSpace(redactCredential(err.Error()))
		reason = strings.ReplaceAll(reason, "\r", " ")
		reason = strings.ReplaceAll(reason, "\n", " ")
		if reason == "" {
			reason = "stream error"
		}
	}
	if cursor == "" {
		cursor = "-"
	} else {
		cursor = redactCredential(cursor)
	}
	_, _ = fmt.Fprintf(
		stderr,
		"events stream disconnected (%s); reconnecting (%d/%d) in %s (cursor=%s)\n",
		reason, attempt, maxRetries, delay, cursor,
	)
}
