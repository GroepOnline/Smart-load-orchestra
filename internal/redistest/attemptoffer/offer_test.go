package attemptoffer

import "testing"

func validOfferKeys() []string {
	return []string{
		"{pool-1}:ctr",
		"{pool-1}:sys:sys-1",
		"{pool-1}:att:att-1",
		"{pool-1}:leases",
		"{pool-1}:sys:sys-1:offers",
	}
}

func validOfferArgs(capCount string, caps ...string) []string {
	args := []string{
		"1000", "2000", "sys-1", "att-1", "job-1", "jit_ephemeral", "container",
		"10", "500", "1024", "0", capCount,
	}
	args = append(args, caps...)
	args = append(args, "budget-1")
	return args
}

func TestParseCapCountBoundsAndPolicyMeta(t *testing.T) {
	keys := validOfferKeys()

	if _, code := Parse(keys[:4], validOfferArgs("0")); code != "ERR_BAD_INPUT" {
		t.Fatalf("short keys = %q, want ERR_BAD_INPUT", code)
	}
	if _, code := Parse([]string{"badkey", "a", "b", "c", "d"}, validOfferArgs("0")); code != "ERR_BAD_INPUT" {
		t.Fatalf("bad pool key = %q, want ERR_BAD_INPUT", code)
	}

	in, code := Parse(keys, validOfferArgs("2", "gpu", "avx2"))
	if code != "" {
		t.Fatalf("expected valid offer parse, got %q", code)
	}
	if len(in.Caps) != 2 || in.Caps[0] != "gpu" || in.Caps[1] != "avx2" || in.BudgetID != "budget-1" {
		t.Fatalf("unexpected parsed caps/budget: caps=%v budget=%q", in.Caps, in.BudgetID)
	}

	for _, bad := range []string{"-1", "not-a-number", "3", "9223372036854775807", "99999999999999999999"} {
		if _, got := Parse(keys, validOfferArgs(bad)); got != "ERR_BAD_INPUT" {
			t.Fatalf("Parse(capCount=%q) = %q, want ERR_BAD_INPUT", bad, got)
		}
	}

	withPolicy := append(validOfferArgs("1", "gpu"), "canary", "sha256:abc", "7")
	in, code = Parse(keys, withPolicy)
	if code != "" || in.PolicyRole != "canary" || in.PolicyDigest != "sha256:abc" || in.PolicyEpoch != 7 {
		t.Fatalf("policy parse = (%+v, %q), want canary/sha256:abc/7", in, code)
	}

	badPolicy := append(validOfferArgs("0"), "canary", "sha256:abc", "-1")
	if _, code := Parse(keys, badPolicy); code != "ERR_BAD_INPUT" {
		t.Fatalf("negative policy epoch = %q, want ERR_BAD_INPUT", code)
	}
}

func TestCheckEligibilityAndWriteAttempt(t *testing.T) {
	in, code := Parse(validOfferKeys(), append(validOfferArgs("1", "gpu"), "active", "sha256:def", "3"))
	if code != "" {
		t.Fatalf("Parse failed: %q", code)
	}

	baseSys := func() map[string]string {
		return map[string]string{
			"status":                "online",
			"hm:jit_ephemeral":      "1",
			"iso:container":         "1",
			"cap:gpu":               "1",
			"max_concurrency":       "4",
			"available_slots":       "2",
			"capacity_cpu_millis":   "2000",
			"capacity_memory_bytes": "4096",
			"capacity_disk_bytes":   "1024",
			"cpu_millis":            "1000",
			"memory_bytes":          "2048",
			"disk_bytes":            "512",
		}
	}
	ctr := map[string]string{"reserved:sys-1": "1"}

	if got := CheckEligibility(baseSys(), ctr, in); got != "" {
		t.Fatalf("eligible system returned %q", got)
	}

	offline := baseSys()
	offline["status"] = "draining"
	if got := CheckEligibility(offline, ctr, in); got != "ERR_SYSTEM_NOT_ONLINE" {
		t.Fatalf("offline = %q, want ERR_SYSTEM_NOT_ONLINE", got)
	}

	noKind := baseSys()
	noKind["hm:jit_ephemeral"] = "0"
	if got := CheckEligibility(noKind, ctr, in); got != "ERR_SYSTEM_NOT_ELIGIBLE" {
		t.Fatalf("noKind = %q, want ERR_SYSTEM_NOT_ELIGIBLE", got)
	}

	noCap := baseSys()
	noCap["cap:gpu"] = "0"
	if got := CheckEligibility(noCap, ctr, in); got != "ERR_SYSTEM_NOT_ELIGIBLE" {
		t.Fatalf("noCap = %q, want ERR_SYSTEM_NOT_ELIGIBLE", got)
	}

	if got := CheckEligibility(baseSys(), map[string]string{"reserved:sys-1": "4"}, in); got != "ERR_SYSTEM_AT_CAPACITY" {
		t.Fatalf("at max concurrency = %q, want ERR_SYSTEM_AT_CAPACITY", got)
	}

	noSlots := baseSys()
	noSlots["available_slots"] = "0"
	if got := CheckEligibility(noSlots, ctr, in); got != "ERR_SYSTEM_AT_CAPACITY" {
		t.Fatalf("noSlots = %q, want ERR_SYSTEM_AT_CAPACITY", got)
	}

	smallCap := baseSys()
	smallCap["capacity_cpu_millis"] = "100"
	if got := CheckEligibility(smallCap, ctr, in); got != "ERR_SYSTEM_NOT_ELIGIBLE" {
		t.Fatalf("smallCap = %q, want ERR_SYSTEM_NOT_ELIGIBLE", got)
	}

	lowCPU := baseSys()
	lowCPU["cpu_millis"] = "100"
	if got := CheckEligibility(lowCPU, ctr, in); got != "ERR_SYSTEM_AT_CAPACITY" {
		t.Fatalf("lowCPU = %q, want ERR_SYSTEM_AT_CAPACITY", got)
	}

	att := map[string]string{}
	WriteAttempt(att, in, 42)
	if att["state"] != "offered" || att["fence"] != "42" || att["policy_role"] != "active" || att["policy_digest"] != "sha256:def" || att["policy_epoch"] != "3" {
		t.Fatalf("unexpected written attempt: %v", att)
	}
}
