package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const defaultBaselinePath = "tools/check-test-only-prod-funcs/baseline.json"

type baselineFile struct {
	Symbols []string `json:"symbols"`
}

func loadBaseline(absRoot, baselineFlag string, explicit bool) (map[string]bool, error) {
	if strings.TrimSpace(baselineFlag) == "" {
		return map[string]bool{}, nil
	}
	resolved := baselineFlag
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(absRoot, resolved)
	}
	raw, err := os.ReadFile(resolved) //nolint:gosec // internal tool reads workspace baseline file
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return map[string]bool{}, nil
		}
		return nil, fmt.Errorf("read baseline %s: %w", resolved, err)
	}
	var parsed baselineFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("parse baseline %s: %w", resolved, err)
	}
	out := make(map[string]bool, len(parsed.Symbols))
	for _, sym := range parsed.Symbols {
		if trimmed := strings.TrimSpace(sym); trimmed != "" {
			out[trimmed] = true
		}
	}
	return out, nil
}

func addImplicitErrorInterfaces(idx *ifaceIndex) {
	errObj := types.Universe.Lookup("error")
	anyObj := types.Universe.Lookup("any")
	if errObj == nil || anyObj == nil {
		return
	}
	errType := errObj.Type()
	anyType := anyObj.Type()
	errorMethod := func() *types.Func {
		sig := types.NewSignatureType(nil, nil, nil, nil, types.NewTuple(types.NewVar(0, nil, "", types.Typ[types.String])), false)
		return types.NewFunc(0, nil, "Error", sig)
	}
	addErrIface := func(method *types.Func) {
		iface := types.NewInterfaceType([]*types.Func{errorMethod(), method}, nil)
		iface.Complete()
		idx.add(iface)
	}

	addErrIface(types.NewFunc(0, nil, "Is", types.NewSignatureType(
		nil, nil, nil,
		types.NewTuple(types.NewVar(0, nil, "", errType)),
		types.NewTuple(types.NewVar(0, nil, "", types.Typ[types.Bool])),
		false,
	)))
	addErrIface(types.NewFunc(0, nil, "As", types.NewSignatureType(
		nil, nil, nil,
		types.NewTuple(types.NewVar(0, nil, "", anyType)),
		types.NewTuple(types.NewVar(0, nil, "", types.Typ[types.Bool])),
		false,
	)))
	addErrIface(types.NewFunc(0, nil, "Unwrap", types.NewSignatureType(
		nil, nil, nil, nil,
		types.NewTuple(types.NewVar(0, nil, "", errType)),
		false,
	)))
	addErrIface(types.NewFunc(0, nil, "Unwrap", types.NewSignatureType(
		nil, nil, nil, nil,
		types.NewTuple(types.NewVar(0, nil, "", types.NewSlice(errType))),
		false,
	)))
}

func applyExportedBaseline(
	candidates []funcCandidate,
	roots map[*types.Func]bool,
	edges map[*types.Func]map[*types.Func]bool,
	baseline map[string]bool,
) ([]funcCandidate, []string, int) {
	reachable := propagateReachable(roots, edges)
	usedBaseline := map[string]bool{}
	ratcheted := 0

	if len(baseline) > 0 {
		added := false
		for _, cand := range candidates {
			if !reachable[cand.obj] && cand.obj.Exported() && baseline[cand.name] {
				roots[cand.obj] = true
				usedBaseline[cand.name] = true
				ratcheted++
				added = true
			}
		}
		if added {
			reachable = propagateReachable(roots, edges)
		}
	}

	var dead []funcCandidate
	for _, cand := range candidates {
		if !reachable[cand.obj] {
			dead = append(dead, cand)
		}
	}

	var stale []string
	for name := range baseline {
		if !usedBaseline[name] {
			stale = append(stale, fmt.Sprintf("%s is a stale baseline entry; remove from baseline", name))
		}
	}
	slices.Sort(stale)
	return dead, stale, ratcheted
}
