package attemptoffer

import (
	"regexp"
	"strconv"
	"strings"
)

// PoolBasePattern matches valid Valkey hash-tag pool key prefixes like "{pool-1}".
var PoolBasePattern = regexp.MustCompile(`^\{[^{}]+\}$`)

// Input holds the parsed arguments for the offer_attempt.lua mirror.
type Input struct {
	Now, LeaseExp, Estimated, CPUNeed, MemNeed, DiskNeed int64
	PolicyEpoch                                          int64
	SysID, AID, JobID, Kind, Isolation, BudgetID         string
	PolicyRole, PolicyDigest                             string
	Caps                                                 []string
}

// PoolShapeBase validates a {pool}:<suffix> key and returns the {pool} prefix.
func PoolShapeBase(key, suffix string) (string, bool) {
	base, ok := strings.CutSuffix(key, suffix)
	if !ok || base == "" || !PoolBasePattern.MatchString(base) {
		return "", false
	}
	return base, true
}

func atoi(s string) int64 {
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

// Parse validates and decodes offer_attempt keys and arguments.
// Returns an empty error code on success or the Lua error string on failure.
func Parse(keys, args []string) (Input, string) {
	if len(keys) != 6 || len(args) < 13 {
		return Input{}, "ERR_BAD_INPUT"
	}
	capCount, err := strconv.Atoi(args[11])
	if err != nil || capCount < 0 || capCount > len(args)-13 {
		return Input{}, "ERR_BAD_INPUT"
	}
	in := Input{
		Now: atoi(args[0]), LeaseExp: atoi(args[1]),
		SysID: args[2], AID: args[3], JobID: args[4], Kind: args[5], Isolation: args[6],
		Estimated: atoi(args[7]), CPUNeed: atoi(args[8]), MemNeed: atoi(args[9]), DiskNeed: atoi(args[10]),
	}
	if !ValidShape(keys, args, in, capCount) {
		return Input{}, "ERR_BAD_INPUT"
	}
	in.Caps = args[12 : 12+capCount]
	in.BudgetID = args[12+capCount]
	if len(args)-capCount == 16 {
		epoch, err := strconv.ParseInt(args[15+capCount], 10, 64)
		if err != nil || epoch < 0 {
			return Input{}, "ERR_BAD_INPUT"
		}
		in.PolicyRole, in.PolicyDigest, in.PolicyEpoch = args[13+capCount], args[14+capCount], epoch
	}
	return in, ""
}

// ValidFields checks that required scalar offer fields are present and in range.
func ValidFields(in Input) bool {
	return in.SysID != "" && in.AID != "" && in.JobID != "" && in.Kind != "" && in.Isolation != "" &&
		in.Estimated >= 1 && in.CPUNeed >= 1 && in.MemNeed >= 1 && in.DiskNeed >= 0
}

// ValidShape verifies key structure and argument arity for offer_attempt.
func ValidShape(keys, args []string, in Input, capCount int) bool {
	base, ok := PoolShapeBase(keys[0], ":ctr")
	if !ok || capCount < 0 || (len(args)-capCount != 13 && len(args)-capCount != 16) || !ValidFields(in) {
		return false
	}
	return keys[1] == base+":sys:"+in.SysID && keys[2] == base+":att:"+in.AID &&
		keys[3] == base+":leases" && keys[4] == base+":sys:"+in.SysID+":offers" &&
		keys[5] == base+":sys:"+in.SysID+":leases"
}

// CheckEligibility verifies system status, handoff mode, isolation, capabilities, and capacity.
// Returns an empty string when eligible or the Lua error code otherwise.
func CheckEligibility(sys, ctr map[string]string, in Input) string {
	if sys["status"] != "online" {
		return "ERR_SYSTEM_NOT_ONLINE"
	}
	if sys["hm:"+in.Kind] != "1" || sys["iso:"+in.Isolation] != "1" {
		return "ERR_SYSTEM_NOT_ELIGIBLE"
	}
	for _, capability := range in.Caps {
		if capability == "" || sys["cap:"+capability] != "1" {
			return "ERR_SYSTEM_NOT_ELIGIBLE"
		}
	}
	return checkCapacity(sys, ctr, in)
}

func checkCapacity(sys, ctr map[string]string, in Input) string {
	maxConcurrency := atoi(sys["max_concurrency"])
	reservedSlots := atoi(ctr["reserved:"+in.SysID])
	if maxConcurrency < 1 || reservedSlots < 0 || reservedSlots >= maxConcurrency {
		return "ERR_SYSTEM_AT_CAPACITY"
	}
	if slots, ok := sys["available_slots"]; ok && atoi(slots) < 1 {
		return "ERR_SYSTEM_AT_CAPACITY"
	}
	if atoi(sys["capacity_cpu_millis"]) < in.CPUNeed || atoi(sys["capacity_memory_bytes"]) < in.MemNeed || atoi(sys["capacity_disk_bytes"]) < in.DiskNeed {
		return "ERR_SYSTEM_NOT_ELIGIBLE"
	}
	if (sys["cpu_millis"] != "" && atoi(sys["cpu_millis"]) < in.CPUNeed) ||
		(sys["memory_bytes"] != "" && atoi(sys["memory_bytes"]) < in.MemNeed) ||
		(sys["disk_bytes"] != "" && atoi(sys["disk_bytes"]) < in.DiskNeed) {
		return "ERR_SYSTEM_AT_CAPACITY"
	}
	return ""
}

// WriteAttempt populates the offered attempt hash fields, including optional ILB policy attribution.
func WriteAttempt(att map[string]string, in Input, fence int64) {
	att["state"] = "offered"
	att["kind"] = in.Kind
	att["sys"] = in.SysID
	att["job"] = in.JobID
	att["budget_id"] = in.BudgetID
	att["isolation"] = in.Isolation
	att["estimated_units"] = strconv.FormatInt(in.Estimated, 10)
	att["revision"] = "0"
	att["created_ms"] = strconv.FormatInt(in.Now, 10)
	att["updated_ms"] = strconv.FormatInt(in.Now, 10)
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(in.LeaseExp, 10)
	att["accept_lease_exp"] = strconv.FormatInt(in.LeaseExp, 10)
	att["capacity_reserved"] = "1"
	ApplyPolicyMeta(att, in)
}

// ApplyPolicyMeta records optional ILB policy attribution fields on an attempt hash.
func ApplyPolicyMeta(att map[string]string, in Input) {
	if in.PolicyRole != "" && in.PolicyDigest != "" {
		att["policy_role"] = in.PolicyRole
		att["policy_digest"] = in.PolicyDigest
		att["policy_epoch"] = strconv.FormatInt(in.PolicyEpoch, 10)
	}
}
