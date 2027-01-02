package ilb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"text/tabwriter"
	"time"

	"github.com/spf13/pflag"
)

// AutoresearchStatus mirrors ILBAutoresearchStatus from the control plane contract.
type AutoresearchStatus struct {
	LastRunAt       *time.Time `json:"last_run_at,omitempty"`
	TriggerSource   string     `json:"trigger_source,omitempty"`
	Outcome         string     `json:"outcome,omitempty"`
	ExportedRecords int        `json:"exported_records"`
	IterationsRun   int        `json:"iterations_run"`
	BaselineScore   float64    `json:"baseline_score"`
	BestScore       float64    `json:"best_score"`
	ShadowDigest    string     `json:"shadow_digest,omitempty"`
	SkippedReason   string     `json:"skipped_reason,omitempty"`
	Error           string     `json:"error,omitempty"`
}

// AutoresearchPassResponse mirrors ILBAutoresearchPassResponse from the control plane contract.
type AutoresearchPassResponse struct {
	DryRun          bool      `json:"dry_run"`
	TriggerSource   string    `json:"trigger_source"`
	Outcome         string    `json:"outcome"`
	ExportedRecords int       `json:"exported_records"`
	IterationsRun   int       `json:"iterations_run"`
	KeptCount       int       `json:"kept_count"`
	BaselineScore   float64   `json:"baseline_score"`
	BestScore       float64   `json:"best_score"`
	ScoreDelta      float64   `json:"score_delta"`
	Staged          bool      `json:"staged"`
	ShadowDigest    string    `json:"shadow_digest,omitempty"`
	CandidateDigest string    `json:"candidate_digest,omitempty"`
	SkippedReason   string    `json:"skipped_reason,omitempty"`
	Error           string    `json:"error,omitempty"`
	CompletedAt     time.Time `json:"completed_at"`
	PolicyRevision  int64     `json:"policy_revision"`
}

func (r runner) autoresearchCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb autoresearch", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb autoresearch does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	var etag string
	if !*common.dryRun {
		etag, err = r.resolveIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
		if err != nil {
			return err
		}
		if err := confirmMutation(stdin, stderr, "autoresearch", etag, *common.yes, false, false); err != nil {
			return err
		}
	} else if fs.Changed("if-match") {
		etag, err = normalizeIfMatch(*common.ifMatch)
		if err != nil {
			return err
		}
	}
	body, err := r.doAutoresearch(ctx, ep, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeAutoresearchOutput(stdout, body, *common.asTable)
}

func (r runner) doAutoresearch(ctx context.Context, ep, etag string, dryRun bool) ([]byte, error) {
	rawurl := ep + PolicyAutoresearchPath
	if dryRun {
		rawurl += "?dry_run=true"
	}
	var hdr http.Header
	if etag != "" {
		hdr = http.Header{"If-Match": {etag}}
	}
	res, err := r.apiDo(ctx, http.MethodPost, rawurl, nil, hdr, dryRun)
	if err != nil {
		return nil, err
	}
	body, err := readBoundedBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, formatHTTPError(http.MethodPost, PolicyAutoresearchPath, res, body)
	}
	return body, nil
}

func writeAutoresearchOutput(w io.Writer, body []byte, asTable bool) error {
	if !asTable {
		if _, err := w.Write(body); err != nil {
			return err
		}
		if len(body) > 0 && body[len(body)-1] != '\n' {
			_, err := w.Write([]byte{'\n'})
			return err
		}
		return nil
	}
	var res AutoresearchPassResponse
	if err := json.Unmarshal(body, &res); err != nil {
		return fmt.Errorf("decode ILB autoresearch response: %w", err)
	}
	return writeAutoresearchTable(w, res)
}

func writeAutoresearchTable(w io.Writer, res AutoresearchPassResponse) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintf(tw, "FIELD\tVALUE\n"); err != nil {
		return err
	}
	rows := [][2]string{
		{"outcome", res.Outcome},
		{"trigger_source", res.TriggerSource},
		{"dry_run", fmt.Sprintf("%t", res.DryRun)},
		{"staged", fmt.Sprintf("%t", res.Staged)},
		{"exported_records", fmt.Sprintf("%d", res.ExportedRecords)},
		{"iterations_run", fmt.Sprintf("%d", res.IterationsRun)},
		{"kept_count", fmt.Sprintf("%d", res.KeptCount)},
		{"baseline_score", fmt.Sprintf("%.4f", res.BaselineScore)},
		{"best_score", fmt.Sprintf("%.4f", res.BestScore)},
		{"score_delta", fmt.Sprintf("%.4f", res.ScoreDelta)},
		{"policy_revision", fmt.Sprintf("rev-%d", res.PolicyRevision)},
		{"completed_at", res.CompletedAt.UTC().Format(time.RFC3339)},
	}
	if res.CandidateDigest != "" {
		rows = append(rows, [2]string{"candidate_digest", shortDigest(res.CandidateDigest)})
	}
	if res.ShadowDigest != "" {
		rows = append(rows, [2]string{"shadow_digest", shortDigest(res.ShadowDigest)})
	}
	if res.SkippedReason != "" {
		rows = append(rows, [2]string{"skipped_reason", res.SkippedReason})
	}
	if res.Error != "" {
		rows = append(rows, [2]string{"error", res.Error})
	}
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", row[0], row[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func appendAutoresearchStatusRows(rows [][2]string, st *AutoresearchStatus) [][2]string {
	if st == nil {
		return rows
	}
	if st.LastRunAt != nil && !st.LastRunAt.IsZero() {
		rows = append(rows, [2]string{"autoresearch_last_run_at", st.LastRunAt.UTC().Format(time.RFC3339)})
	}
	if st.TriggerSource != "" {
		rows = append(rows, [2]string{"autoresearch_trigger_source", st.TriggerSource})
	}
	if st.Outcome != "" {
		rows = append(rows, [2]string{"autoresearch_outcome", st.Outcome})
	}
	rows = append(rows,
		[2]string{"autoresearch_exported_records", fmt.Sprintf("%d", st.ExportedRecords)},
		[2]string{"autoresearch_iterations_run", fmt.Sprintf("%d", st.IterationsRun)},
		[2]string{"autoresearch_baseline_score", fmt.Sprintf("%.4f", st.BaselineScore)},
		[2]string{"autoresearch_best_score", fmt.Sprintf("%.4f", st.BestScore)},
	)
	if st.ShadowDigest != "" {
		rows = append(rows, [2]string{"autoresearch_shadow_digest", shortDigest(st.ShadowDigest)})
	}
	if st.SkippedReason != "" {
		rows = append(rows, [2]string{"autoresearch_skipped_reason", st.SkippedReason})
	}
	if st.Error != "" {
		rows = append(rows, [2]string{"autoresearch_error", st.Error})
	}
	return rows
}
