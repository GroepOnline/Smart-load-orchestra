// Package configs embeds non-secret Class-C configuration files used by tooling
// and simulations so defaults stay data-driven rather than hardcoded in Go.
package configs

import _ "embed"

// ILBOptimizerJSON holds the default Class-C configuration for ILB policy
// optimization (weights, objective scaling, search bounds, and sweep defaults).
//
//go:embed ilb-optimizer.json
var ILBOptimizerJSON []byte
