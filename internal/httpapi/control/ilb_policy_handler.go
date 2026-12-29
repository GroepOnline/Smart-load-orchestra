package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type ilbWeightsPayload struct {
	Fit      float64 `json:"fit"`
	Load     float64 `json:"load"`
	Pressure float64 `json:"pressure"`
	Latency  float64 `json:"latency"`
	Health   float64 `json:"health"`
	Cost     float64 `json:"cost"`
}

type ilbPSILimitsPayload struct {
	CPUAvg10    int64 `json:"cpu_avg10"`
	MemoryAvg10 int64 `json:"memory_avg10"`
	IOAvg10     int64 `json:"io_avg10"`
	MaxAgeMs    int64 `json:"max_age_ms"`
}

type ilbPolicyPayload struct {
	EWMADecay               float64             `json:"ewma_decay"`
	PeakDecay               float64             `json:"peak_decay"`
	UCB1Mu                  float64             `json:"ucb1_mu"`
	DiscountGamma           float64             `json:"discount_gamma"`
	Weights                 ilbWeightsPayload   `json:"weights"`
	PSILimits               ilbPSILimitsPayload `json:"psi_limits"`
	MaxErrorStreak          int64               `json:"max_error_streak"`
	ErrorStreakCooldownMs   int64               `json:"error_streak_cooldown_ms"`
	LatencySaturationMs     int64               `json:"latency_saturation_ms"`
	CostSaturationUnits     float64             `json:"cost_saturation_units"`
	FitSaturation           float64             `json:"fit_saturation"`
	TierHysteresis          float64             `json:"tier_hysteresis"`
	TopKPerBudget           int                 `json:"top_k_per_budget"`
	MaxBurstStartsPerMinute int64               `json:"max_burst_starts_per_minute"`
	SourceClassCaps         map[string]int64    `json:"source_class_caps,omitempty"`
	MinEstimatedUnits       int64               `json:"min_estimated_units"`
}

func (p ilbPolicyPayload) toPolicyConfig() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay:     p.EWMADecay,
		PeakDecay:     p.PeakDecay,
		UCB1Mu:        p.UCB1Mu,
		DiscountGamma: p.DiscountGamma,
		Weights: ilb.Weights{
			Fit:      p.Weights.Fit,
			Load:     p.Weights.Load,
			Pressure: p.Weights.Pressure,
			Latency:  p.Weights.Latency,
			Health:   p.Weights.Health,
			Cost:     p.Weights.Cost,
		},
		PSILimits: ilb.PSILimits{
			CPUAvg10:    p.PSILimits.CPUAvg10,
			MemoryAvg10: p.PSILimits.MemoryAvg10,
			IOAvg10:     p.PSILimits.IOAvg10,
			MaxAgeMs:    p.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak:          p.MaxErrorStreak,
		ErrorStreakCooldownMs:   p.ErrorStreakCooldownMs,
		LatencySaturationMs:     p.LatencySaturationMs,
		CostSaturationUnits:     p.CostSaturationUnits,
		FitSaturation:           p.FitSaturation,
		TierHysteresis:          p.TierHysteresis,
		TopKPerBudget:           p.TopKPerBudget,
		MaxBurstStartsPerMinute: p.MaxBurstStartsPerMinute,
		SourceClassCaps:         p.SourceClassCaps,
		MinEstimatedUnits:       p.MinEstimatedUnits,
	}
}

func parseDryRunParam(r *http.Request) (*bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("dry_run"))
	if raw == "" {
		return nil, nil
	}
	switch strings.ToLower(raw) {
	case "true", "1":
		v := true
		return &v, nil
	case "false", "0":
		v := false
		return &v, nil
	default:
		return nil, transportBadRequest("dry_run must be a boolean")
	}
}

func parseIfMatchHeader(r *http.Request) (string, error) {
	vals := r.Header.Values("If-Match")
	if len(vals) == 0 || strings.TrimSpace(vals[0]) == "" {
		return "", &controlsvc.ControlError{
			Code:       controlsvc.ErrCodePreconditionRequired,
			StatusHint: http.StatusPreconditionRequired,
			Title:      http.StatusText(http.StatusPreconditionRequired),
			Detail:     "If-Match precondition header is required",
		}
	}
	if len(vals) > 1 {
		return "", transportBadRequest("duplicate If-Match header")
	}
	return vals[0], nil
}

type ilbPolicyService interface {
	GetILBPolicyStatus(ctx context.Context) (controlsvc.ILBPolicyStatus, int64, error)
	StageShadowILBPolicy(ctx context.Context, opts controlsvc.MutateOptions, candidate ilb.PolicyConfig) (controlsvc.ILBPolicyStatus, int64, error)
	PromoteShadowILBPolicy(ctx context.Context, opts controlsvc.MutateOptions, gate controlsvc.ILBPromotionGate) (controlsvc.ILBPolicyStatus, int64, error)
	RollbackILBPolicy(ctx context.Context, opts controlsvc.MutateOptions) (controlsvc.ILBPolicyStatus, int64, error)
}

func setRevisionETag(w http.ResponseWriter, rev int64) {
	if etag := revisionETag(rev); etag != nil && *etag != "" {
		w.Header().Set("ETag", *etag)
	}
}

func mountILBPolicyRoutes(mux *http.ServeMux, svc ilbPolicyService) {
	mux.HandleFunc("GET /v1/control/policy/ilb", func(w http.ResponseWriter, r *http.Request) {
		status, rev, err := svc.GetILBPolicyStatus(r.Context())
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		setRevisionETag(w, rev)
		problem.WriteJSON(w, http.StatusOK, status)
	})

	mux.HandleFunc("PUT /v1/control/policy/ilb/shadow", func(w http.ResponseWriter, r *http.Request) {
		ifMatch, err := parseIfMatchHeader(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		dryRun, err := parseDryRunParam(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		var payload ilbPolicyPayload
		if err := decodeStrictJSONBody(r.Body, &payload); err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		status, rev, err := svc.StageShadowILBPolicy(r.Context(), conditionalMutationOptions(r.Context(), ifMatch, dryRun), payload.toPolicyConfig())
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		setRevisionETag(w, rev)
		problem.WriteJSON(w, http.StatusOK, status)
	})

	mux.HandleFunc("POST /v1/control/policy/ilb/promote", func(w http.ResponseWriter, r *http.Request) {
		ifMatch, err := parseIfMatchHeader(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		dryRun, err := parseDryRunParam(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		var gate controlsvc.ILBPromotionGate
		if err := decodeOptionalJSONBody(r.Body, &gate); err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		status, rev, err := svc.PromoteShadowILBPolicy(r.Context(), conditionalMutationOptions(r.Context(), ifMatch, dryRun), gate)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		setRevisionETag(w, rev)
		problem.WriteJSON(w, http.StatusOK, status)
	})

	mux.HandleFunc("POST /v1/control/policy/ilb/rollback", func(w http.ResponseWriter, r *http.Request) {
		ifMatch, err := parseIfMatchHeader(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		dryRun, err := parseDryRunParam(r)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		status, rev, err := svc.RollbackILBPolicy(r.Context(), conditionalMutationOptions(r.Context(), ifMatch, dryRun))
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		setRevisionETag(w, rev)
		problem.WriteJSON(w, http.StatusOK, status)
	})
}

func decodeStrictJSONBody(body io.Reader, dst any) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return transportBadRequest("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return transportBadRequest("invalid JSON request body")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return transportBadRequest("unexpected trailing JSON data")
	}
	return nil
}

func decodeOptionalJSONBody(body io.Reader, dst any) error {
	if body == nil {
		return nil
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return transportBadRequest("invalid JSON request body")
	}
	return nil
}
