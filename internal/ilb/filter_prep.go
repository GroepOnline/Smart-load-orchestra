package ilb

const smallFilterPrepLimit = 4

type preparedToolchainReq struct {
	toolchain     string
	versionSpec   string
	specParts     [3]string
	specCount     int
	specValid     bool
	components    []string
	missingReason string
}

// preparedJobFilter pre-parses job-invariant toolchain version specs and
// lazily caches per-requirement missing-reason strings across all candidate
// evaluations in a single Schedule call.
type preparedJobFilter struct {
	toolchainsSmall    [smallFilterPrepLimit]preparedToolchainReq
	toolchainsLen      int
	toolchainsOverflow []preparedToolchainReq

	capMissingSmall    [smallFilterPrepLimit]string
	capMissingOverflow []string
}

func (p *preparedJobFilter) init(job *JobInput) {
	n := len(job.RequiredToolchains)
	p.toolchainsLen = n
	if n == 0 {
		return
	}
	var dst []preparedToolchainReq
	if n <= smallFilterPrepLimit {
		dst = p.toolchainsSmall[:n]
	} else {
		p.toolchainsOverflow = make([]preparedToolchainReq, n)
		dst = p.toolchainsOverflow
	}
	for i := range n {
		req := &job.RequiredToolchains[i]
		parts, count, ok := parseToolchainVersion(req.VersionSpec, false)
		dst[i] = preparedToolchainReq{
			toolchain:   req.Toolchain,
			versionSpec: req.VersionSpec,
			specParts:   parts,
			specCount:   count,
			specValid:   ok,
			components:  req.Components,
		}
	}
}

func (p *preparedJobFilter) toolchainAt(i int) *preparedToolchainReq {
	if p.toolchainsOverflow != nil {
		return &p.toolchainsOverflow[i]
	}
	return &p.toolchainsSmall[i]
}

func (p *preparedJobFilter) capabilityMissingReason(i int, capability string, total int) string {
	if total <= smallFilterPrepLimit {
		if p.capMissingSmall[i] == "" {
			p.capMissingSmall[i] = "capability_missing:" + capability
		}
		return p.capMissingSmall[i]
	}
	if p.capMissingOverflow == nil {
		p.capMissingOverflow = make([]string, total)
	}
	if p.capMissingOverflow[i] == "" {
		p.capMissingOverflow[i] = "capability_missing:" + capability
	}
	return p.capMissingOverflow[i]
}

func (req *preparedToolchainReq) missingReasonString() string {
	if req.missingReason == "" {
		req.missingReason = "toolchain_missing:" + req.toolchain + ":" + req.versionSpec
	}
	return req.missingReason
}

// reasonSlab is a lazily-allocated per-Schedule buffer for candidate rejection
// reasons. When no candidates are rejected, buf stays nil (zero allocations).
// Each rejected candidate receives a 3-index slice buf[start:end:end] so
// subsequent appends by callers cannot alias adjacent candidates' reasons.
type reasonSlab struct {
	buf  []string
	hint int
}

func newReasonSlab(scopedCount int) reasonSlab {
	if scopedCount <= 16 {
		return reasonSlab{hint: max(2, scopedCount)}
	}
	return reasonSlab{hint: scopedCount + scopedCount/4}
}

func (s *reasonSlab) add(reason string) {
	if s.buf == nil && s.hint > 0 {
		s.buf = make([]string, 0, s.hint)
	}
	s.buf = append(s.buf, reason)
}

func filterReasonsWithPrep(
	sys *SystemInput,
	job *JobInput,
	policy *PolicyConfig,
	nowMs int64,
	prep *preparedJobFilter,
	slab *reasonSlab,
) []string {
	var local reasonSlab
	dst := slab
	if dst == nil {
		dst = &local
	}
	start := len(dst.buf)

	appendFitReasonsWithPrep(dst, sys, job, prep)
	appendPSIReasons(dst, sys, policy.PSILimits, nowMs)
	if policy.MaxErrorStreak >= 0 && sys.Learn.ErrStreak > policy.MaxErrorStreak &&
		(policy.ErrorStreakCooldownMs <= 0 || !sys.Learn.hasOutcome() || !elapsedBeyond(nowMs, sys.Learn.LastOutcomeMs, policy.ErrorStreakCooldownMs)) {
		dst.add("error_streak")
	}
	if job.HandoffMode == HandoffBurst {
		cap := minPositive(sys.MaxBurstStartsPerMinute, policy.MaxBurstStartsPerMinute)
		if cap > 0 && sys.BurstStartsRecent >= cap {
			dst.add("burst_limited")
		}
	}

	end := len(dst.buf)
	if end == start {
		return nil
	}
	return dst.buf[start:end:end]
}

// appendFitReasonsWithPrep appends the static fit, capability, toolchain, and
// capacity mismatches for one system.
func appendFitReasonsWithPrep(
	dst *reasonSlab,
	sys *SystemInput,
	job *JobInput,
	prep *preparedJobFilter,
) {
	appendStaticFitReasonsWithPrep(dst, sys, job, prep)
	if sys.MaxConcurrency > 0 && sys.InFlight >= sys.MaxConcurrency {
		dst.add("at_capacity")
	}
}

// appendStaticFitReasonsWithPrep appends non-capacity static placement
// mismatches (online status, isolation, handoff mode, capabilities,
// toolchains, and node resources) for one system.
func appendStaticFitReasonsWithPrep(
	dst *reasonSlab,
	sys *SystemInput,
	job *JobInput,
	prep *preparedJobFilter,
) {
	if sys.Status != StatusOnline {
		dst.add("system_not_online")
	}
	if job.RequiredIsolation != "" && !contains(sys.SupportedIsolation, job.RequiredIsolation) {
		dst.add("isolation_unsupported")
	}
	if job.HandoffMode != "" && !contains(sys.HandoffModes, job.HandoffMode) {
		dst.add("handoff_unsupported")
	}
	if prep != nil && (len(job.RequiredCapabilities) > 0 || prep.toolchainsLen > 0) {
		appendCapabilityAndToolchainReasons(dst, sys, job, prep)
	}
	if sys.Resources.CPUMillis < job.Resources.CPUMillis ||
		sys.Resources.MemoryBytes < job.Resources.MemoryBytes ||
		sys.Resources.DiskBytes < job.Resources.DiskBytes {
		dst.add("insufficient_resources")
	}
}

// systemSatisfiesStaticFit reports whether sys satisfies all non-capacity
// static placement predicates for job, short-circuiting on the first mismatch
// without allocating rejection reason slices or formatted strings.
func systemSatisfiesStaticFit(sys *SystemInput, job *JobInput, prep *preparedJobFilter) bool {
	if sys.Status != StatusOnline {
		return false
	}
	if sys.Resources.CPUMillis < job.Resources.CPUMillis ||
		sys.Resources.MemoryBytes < job.Resources.MemoryBytes ||
		sys.Resources.DiskBytes < job.Resources.DiskBytes {
		return false
	}
	if job.RequiredIsolation != "" && !contains(sys.SupportedIsolation, job.RequiredIsolation) {
		return false
	}
	if job.HandoffMode != "" && !contains(sys.HandoffModes, job.HandoffMode) {
		return false
	}
	return systemSatisfiesCapabilitiesAndToolchains(sys, job, prep)
}

func systemSatisfiesCapabilitiesAndToolchains(sys *SystemInput, job *JobInput, prep *preparedJobFilter) bool {
	if prep == nil {
		return true
	}
	for _, capability := range job.RequiredCapabilities {
		if !contains(sys.Capabilities, capability) {
			return false
		}
	}
	for i := range prep.toolchainsLen {
		if !systemSatisfiesPreparedToolchain(sys, prep.toolchainAt(i)) {
			return false
		}
	}
	return true
}

func appendCapabilityAndToolchainReasons(
	dst *reasonSlab,
	sys *SystemInput,
	job *JobInput,
	prep *preparedJobFilter,
) {
	totalCaps := len(job.RequiredCapabilities)
	for i, capability := range job.RequiredCapabilities {
		if !contains(sys.Capabilities, capability) {
			dst.add(prep.capabilityMissingReason(i, capability, totalCaps))
		}
	}
	for i := range prep.toolchainsLen {
		req := prep.toolchainAt(i)
		if !systemSatisfiesPreparedToolchain(sys, req) {
			dst.add(req.missingReasonString())
		}
	}
}

func toolchainVersionSatisfiesParsed(specParts [3]string, specCount int, version string) bool {
	versionParts, _, ok := parseToolchainVersion(version, true)
	if !ok {
		return false
	}
	for i := range specCount {
		if specParts[i] != versionParts[i] {
			return false
		}
	}
	return true
}

func toolchainComponentsSatisfied(have, want []string) bool {
	if len(want) == 0 {
		return true
	}
	if len(have) <= 16 || len(want) <= 4 {
		for _, component := range want {
			if !contains(have, component) {
				return false
			}
		}
		return true
	}
	present := make(map[string]struct{}, len(have))
	for _, component := range have {
		present[component] = struct{}{}
	}
	for _, component := range want {
		if _, ok := present[component]; !ok {
			return false
		}
	}
	return true
}

func systemSatisfiesPreparedToolchain(sys *SystemInput, req *preparedToolchainReq) bool {
	if !req.specValid {
		return false
	}
	for i := range sys.ToolchainCapabilities {
		capability := &sys.ToolchainCapabilities[i]
		if capability.Toolchain != req.toolchain || !toolchainVersionSatisfiesParsed(req.specParts, req.specCount, capability.Version) {
			continue
		}
		if toolchainComponentsSatisfied(capability.Components, req.components) {
			return true
		}
	}
	return false
}

// appendPSIReasons appends every pressure limit the system currently violates.
func appendPSIReasons(dst *reasonSlab, sys *SystemInput, limits PSILimits, nowMs int64) {
	if limits.MaxAgeMs > 0 && (sys.PSI.AsOfMs <= 0 || nowMs-sys.PSI.AsOfMs > limits.MaxAgeMs) {
		dst.add("psi_stale")
	}
	if limits.CPUAvg10 > 0 && sys.PSI.CPUAvg10 > limits.CPUAvg10 {
		dst.add("psi_cpu")
	}
	if limits.MemoryAvg10 > 0 && sys.PSI.MemoryAvg10 > limits.MemoryAvg10 {
		dst.add("psi_memory")
	}
	if limits.IOAvg10 > 0 && sys.PSI.IOAvg10 > limits.IOAvg10 {
		dst.add("psi_io")
	}
}
