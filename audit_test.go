package acclient

import (
	"testing"
	"time"
)

func TestAuditHourUsesGMT0(t *testing.T) {
	// 2026-12-09 01:30 in GMT+7 is 2026-12-08 18:30 GMT+0
	loc := time.FixedZone("ICT", 7*3600)
	got := AuditHour(time.Date(2026, 12, 9, 1, 30, 0, 0, loc))
	if got != 2026120818 {
		t.Fatalf("want 2026120818, got %d", got)
	}
}
