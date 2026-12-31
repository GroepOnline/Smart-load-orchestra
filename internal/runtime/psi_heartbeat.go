package runtime

import (
	"errors"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Kernel PSI avg10 percentages span [0, 100]; micro-percent scaling maps 100%
// to 100_000_000 while timestamps stay within IEEE-754 safe integer bounds.
// source: https://docs.kernel.org/accounting/psi.html
// checked: 2026-12-28
const (
	psiMicroScale      int64 = 1_000_000
	psiPercentMicroMax int64 = 100_000_000
	psiSafeInt64Max    int64 = 1<<53 - 1
)

func psiPercentToMicro(pct float64) int64 {
	if math.IsNaN(pct) || math.IsInf(pct, 0) || pct <= 0 {
		return 0
	}
	v := int64(math.Round(pct * float64(psiMicroScale)))
	if v < 0 {
		return 0
	}
	if v > psiPercentMicroMax {
		return psiPercentMicroMax
	}
	return v
}

// attachHeartbeatPSI samples Linux PSI via reader and populates hb's optional
// PSI fields with micro-percent avg10 readings and a Unix millisecond
// timestamp. When reader returns ErrPSIUnavailable (e.g. non-Linux host or
// absent procfs), PSI fields are left nil and no error is returned so callers
// never fabricate zeros. Parse errors leave PSI fields nil and return the
// error for diagnostic logging.
func attachHeartbeatPSI(hb *Heartbeat, reader *PSIReader, clock domain.Clock) error {
	if hb == nil {
		return nil
	}
	if reader == nil {
		reader = NewPSIReader("")
	}
	snap, err := reader.Read()
	if err != nil {
		if errors.Is(err, ErrPSIUnavailable) {
			return nil
		}
		return err
	}
	var nowMs int64
	if clock != nil {
		nowMs = clock.Now().UTC().UnixMilli()
	} else {
		nowMs = sysclock.NowUTC().UnixMilli()
	}
	if nowMs < 1 || nowMs > psiSafeInt64Max {
		return nil
	}
	cpu := psiPercentToMicro(snap.CPU.Some.Avg10)
	mem := psiPercentToMicro(snap.Memory.Some.Avg10)
	io := psiPercentToMicro(snap.IO.Some.Avg10)
	hb.CPUAvg10Micro = &cpu
	hb.MemoryAvg10Micro = &mem
	hb.IOAvg10Micro = &io
	hb.AsOfMs = &nowMs
	return nil
}
