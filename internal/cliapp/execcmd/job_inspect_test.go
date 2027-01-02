package execcmd

import (
	"bytes"
	"strings"
	"testing"
	"time"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func TestWriteJobDiagnosticsReportFullAndEmpty(t *testing.T) {
	poolID := "polp_01"
	profileID := "prf_01"
	cacheStoreID := "csh_01"
	latestAtt := "att_02"
	envName := "UPSTREAM_SHA"
	needsID := "build"
	req := true
	dur := int64(1250)
	hits := int64(8)
	misses := int64(2)
	rHits := int64(4)
	rMisses := int64(1)
	ports := []int32{5432, 6379}
	refs := []string{"postgres"}
	svcs := []telemetryhttp.JobDiagnosticsService{
		{Name: "postgres", Image: "postgres@sha256:aaa", Ports: &ports},
	}
	deps := []telemetryhttp.JobDiagnosticsDependency{
		{
			JobId: "job_up",
			OutputInputs: &[]telemetryhttp.JobDiagnosticsOutputInput{
				{Key: "sha", Env: &envName, NeedsJobId: &needsID, Required: &req},
				{Key: "raw"},
			},
		},
		{JobId: "job_plain"},
	}
	envMap := map[string]string{"B": "2", "A": "1"}
	needsMap := map[string]string{"build.sha": "deadbeef"}
	outMap := map[string]string{"result": "err"}
	attOut := map[string]string{"step": "failed"}

	full := telemetryhttp.JobDiagnostics{
		JobId:            "job_01",
		Revision:         4,
		State:            "failed",
		PoolId:           &poolID,
		ProfileId:        &profileID,
		CacheStoreId:     &cacheStoreID,
		Priority:         50,
		UpdatedAt:        time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
		LatestAttemptId:  &latestAtt,
		ServiceRefs:      &refs,
		Services:         &svcs,
		DependsOn:        &deps,
		Outputs:          &outMap,
		ResolvedOutputs:  &telemetryhttp.JobDiagnosticsResolvedOutputs{Env: &envMap, Needs: &needsMap},
		OutputsTruncated: true,
		Attempts: []telemetryhttp.JobDiagnosticsAttempt{
			{
				Id:                 "att_02",
				State:              "failed",
				SystemId:           "sys_01",
				MeasuredDurationMs: &dur,
				CacheTelemetry: &telemetryhttp.JobDiagnosticsCacheTelemetry{
					Hits: &hits, Misses: &misses, RemoteHits: &rHits, RemoteMisses: &rMisses,
				},
				Outputs: &attOut,
			},
			{
				Id:       "att_01",
				State:    "running",
				SystemId: "sys_02",
			},
		},
		LatestAttemptLogs: []telemetryhttp.LogRecord{
			{Offset: 10, Message: "build failed"},
		},
		LogTailTruncated: true,
	}

	var buf bytes.Buffer
	if err := WriteJobDiagnosticsReport(&buf, full); err != nil {
		t.Fatalf("WriteJobDiagnosticsReport(full): %v", err)
	}
	out := buf.String()
	for _, want := range []string{
		"JOB", "job_01 (rev 4)", "CACHE STORE", "csh_01", "LATEST ATTEMPT", "att_02",
		"SIDECARS", "refs: postgres", "ports=[5432,6379]",
		"DAG OUTPUT BINDINGS", "job_up.sha -> env:UPSTREAM_SHA, needs:build, required",
		"job_up.raw -> (default)", "job_plain (no output_inputs)",
		"OUTPUTS (truncated)", "resolved.env.A = 1", "resolved.needs.build.sha = deadbeef", "job.outputs.result = err",
		"80% (8/10 local, 4/5 remote)", "LATEST ATTEMPT LOGS (tail truncated)", "[10] build failed",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("full report missing %q:\n%s", want, out)
		}
	}

	var emptyBuf bytes.Buffer
	if err := WriteJobDiagnosticsReport(&emptyBuf, telemetryhttp.JobDiagnostics{
		JobId:     "job_empty",
		Revision:  1,
		State:     "queued",
		UpdatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("WriteJobDiagnosticsReport(empty): %v", err)
	}
	emptyOut := emptyBuf.String()
	if !strings.Contains(emptyOut, "(none)") || !strings.Contains(emptyOut, "(no logs)") {
		t.Errorf("empty report missing empty markers:\n%s", emptyOut)
	}
}
