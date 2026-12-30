package clock

import (
	"testing"
	"time"
)

func TestSystemAndUTCClocks(t *testing.T) {
	before := time.Now().Add(-time.Second)
	gotLocal := Now()
	gotUTC := NowUTC()
	after := time.Now().Add(time.Second)

	if gotLocal.Before(before) || gotLocal.After(after) {
		t.Fatalf("Now() = %v outside [%v, %v]", gotLocal, before, after)
	}
	if gotUTC.Location() != time.UTC {
		t.Fatalf("NowUTC() location = %v, want UTC", gotUTC.Location())
	}
	if gotUTC.Before(before) || gotUTC.After(after) {
		t.Fatalf("NowUTC() = %v outside [%v, %v]", gotUTC, before, after)
	}
}
