// Package ilb contains the deterministic, self-learning workload scoring
// policy: fixed-point (micro-unit) math with explicit FMA-guarded floats,
// Peak-EWMA + Discounted-UCB1 scoring, an admission gate, per-system filters,
// a multi-tier cascade, and top-K-per-budget_ref winner selection. All policy
// arrives as PolicyConfig data; all time arrives as nowMs parameters so the
// package stays bit-identical across amd64 and arm64.
package ilb
