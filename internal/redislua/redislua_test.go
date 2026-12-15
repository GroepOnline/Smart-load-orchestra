package redislua

import "testing"

func TestHashTagAndSlot(t *testing.T) {
	if got := HashTag("plain"); got != "plain" {
		t.Fatalf("HashTag(plain) = %q, want plain", got)
	}
	if got := HashTag("{}empty"); got != "{}empty" {
		t.Fatalf("HashTag({}empty) = %q, want {}empty", got)
	}
	if got := HashTag("{pool:p1}:att:a1"); got != "pool:p1" {
		t.Fatalf("HashTag({pool:p1}:att:a1) = %q, want pool:p1", got)
	}
	if !SameSlot("{pool:p1}:ctr", "{pool:p1}:leases") {
		t.Fatal("keys sharing hash tag must land in same slot")
	}
	if Slot("123456789") != 0x31C3%(1<<14) {
		t.Fatalf("Slot(123456789) = %d, want %d", Slot("123456789"), 0x31C3%(1<<14))
	}
}

func TestScriptsRegistry(t *testing.T) {
	if len(Scripts) != 21 {
		t.Fatalf("len(Scripts) = %d, want 21", len(Scripts))
	}
	for _, s := range Scripts {
		if ScriptBySHA(s.SHA) != s {
			t.Fatalf("ScriptBySHA(%s) mismatch", s.SHA)
		}
		if MustScript(s.Name) != s {
			t.Fatalf("MustScript(%s) mismatch", s.Name)
		}
		if s.Name == "" || s.Src == "" || len(s.SHA) != 40 {
			t.Fatalf("script %+v malformed", s)
		}
	}
	if ScriptBySHA("0000000000000000000000000000000000000000") != nil {
		t.Fatal("ScriptBySHA returned non-nil for unknown SHA")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustScript(unknown) did not panic")
		}
	}()
	MustScript("no_such_script")
}

func TestControlScriptsRegistry(t *testing.T) {
	if len(ControlScripts) != 37 {
		t.Fatalf("len(ControlScripts) = %d, want 37", len(ControlScripts))
	}
	for _, s := range ControlScripts {
		if ControlScriptBySHA(s.SHA) != s {
			t.Fatalf("ControlScriptBySHA(%s) mismatch", s.SHA)
		}
		if MustControlScript(s.Name) != s {
			t.Fatalf("MustControlScript(%s) mismatch", s.Name)
		}
		if s.Name == "" || s.Src == "" || len(s.SHA) != 40 {
			t.Fatalf("control script %+v malformed", s)
		}
	}
	if ControlScriptBySHA("0000000000000000000000000000000000000000") != nil {
		t.Fatal("ControlScriptBySHA returned non-nil for unknown SHA")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustControlScript(unknown) did not panic")
		}
	}()
	MustControlScript("no_such_control_script")
}
