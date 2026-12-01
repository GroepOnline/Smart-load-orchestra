//go:build tools

// Package futuredeps pins reviewed libraries that are reserved for later
// milestones. The tools build tag keeps them out of every binary while still
// letting go mod tidy account for the modules.
package futuredeps

import (
	_ "github.com/actions/scaleset"
	_ "github.com/containerd/cgroups/v3"
	_ "github.com/golang-jwt/jwt/v5"
	_ "github.com/moby/moby/client"
)
