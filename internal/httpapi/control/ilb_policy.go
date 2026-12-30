package control

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

func mountILBPolicyRoutes(svc *controlsvc.Service, next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/control/policy/ilb", func(w http.ResponseWriter, r *http.Request) {
		status, rev, err := svc.GetILBPolicyStatus(r.Context())
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.HandleFunc("PUT /v1/control/policy/ilb/shadow", func(w http.ResponseWriter, r *http.Request) {
		var req controlsvc.StageShadowILBPolicyRequest
		if err := decodeSingleJSONBody(r, &req, false); err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		opts := ilbPolicyMutateOptions(r)
		status, rev, err := svc.StageShadowILBPolicy(r.Context(), opts, req)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.HandleFunc("PUT /v1/control/policy/ilb/canary", func(w http.ResponseWriter, r *http.Request) {
		var req controlsvc.ConfigureILBCanaryRequest
		if err := decodeSingleJSONBody(r, &req, false); err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		opts := ilbPolicyMutateOptions(r)
		status, rev, err := svc.ConfigureILBCanary(r.Context(), opts, req)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.HandleFunc("PUT /v1/control/policy/ilb/guardrails", func(w http.ResponseWriter, r *http.Request) {
		var req controlsvc.UpdateILBSLOGuardrailsRequest
		if err := decodeSingleJSONBody(r, &req, false); err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		opts := ilbPolicyMutateOptions(r)
		status, rev, err := svc.UpdateILBSLOGuardrails(r.Context(), opts, req)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.HandleFunc("POST /v1/control/policy/ilb/promote", func(w http.ResponseWriter, r *http.Request) {
		var req controlsvc.PromoteShadowILBPolicyRequest
		if err := decodeSingleJSONBody(r, &req, true); err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		opts := ilbPolicyMutateOptions(r)
		status, rev, err := svc.PromoteShadowILBPolicy(r.Context(), opts, req)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.HandleFunc("POST /v1/control/policy/ilb/rollback", func(w http.ResponseWriter, r *http.Request) {
		opts := ilbPolicyMutateOptions(r)
		status, rev, err := svc.RollbackILBPolicy(r.Context(), opts)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		writeILBPolicyJSON(w, rev, status)
	})
	mux.Handle("/", next)
	return mux
}

func ilbPolicyMutateOptions(r *http.Request) controlsvc.MutateOptions {
	ifMatch := r.Header.Get("If-Match")
	var dryRun *bool
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("dry_run")), "true") {
		v := true
		dryRun = &v
	}
	return conditionalMutationOptions(r.Context(), ifMatch, dryRun)
}

func decodeSingleJSONBody(r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return io.EOF
	}
	raw, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		if allowEmpty {
			return nil
		}
		return io.EOF
	}
	return json.Unmarshal(raw, dst)
}

func writeILBPolicyJSON(w http.ResponseWriter, rev int64, payload any) {
	w.Header().Set("Content-Type", "application/json")
	if etag := revisionETag(rev); etag != nil {
		w.Header().Set("ETag", *etag)
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(payload)
}
