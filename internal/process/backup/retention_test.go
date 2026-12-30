package backup

import (
	"slices"
	"testing"
	"time"
)

func int32Ptr(v int32) *int32 { return &v }

func TestPolicyTagRoundTrip(t *testing.T) {
	p := CopiesPolicy{Daily: int32Ptr(7), Weekly: int32Ptr(4), Monthly: int32Ptr(12)}
	tag := p.Tag()
	if tag != "d7-w4-m12-y0" {
		t.Fatalf("Tag() = %q, want d7-w4-m12-y0", tag)
	}
	got, ok := ParsePolicyTag("policy:" + tag)
	if !ok {
		t.Fatalf("ParsePolicyTag failed for %q", tag)
	}
	if intVal(got.Daily) != 7 || intVal(got.Weekly) != 4 || intVal(got.Monthly) != 12 || got.Yearly != nil {
		t.Fatalf("round-trip = %+v", got)
	}
}

func TestSelectForgettable_LoweringRetentionNeverDeletesEarly(t *testing.T) {
	// Criterion 9: 7 daily snapshots created with daily:7, then backup.yml is lowered to daily:1.
	base := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
	origPolicy := CopiesPolicy{Daily: int32Ptr(7)}
	var snaps []SnapshotRecord
	for i := 0; i < 7; i++ {
		created := base.Add(time.Duration(i) * 24 * time.Hour)
		snaps = append(snaps, SnapshotRecord{
			ID:          "snap-" + created.Format("20060102"),
			CreatedAt:   created,
			Policy:      origPolicy,
			RetainUntil: RetainUntil(created, origPolicy),
		})
	}

	// Evaluate on day 6 (2026-12-26 03:00 UTC) with lowered policy daily:1.
	// Every snapshot's RetainUntil is still in the future (oldest is 2026-12-27 02:00 UTC).
	now := base.Add(6*24*time.Hour + time.Hour)
	keep, forget := SelectForgettable(snaps, true, CopiesPolicy{Daily: int32Ptr(1)}, now)
	if len(forget) != 0 {
		t.Fatalf("lowering daily:7 -> daily:1 forgot %v early; want none", forget)
	}
	if len(keep) != 7 {
		t.Fatalf("keep = %d, want 7", len(keep))
	}
}

func TestSelectForgettable_BackupFalseNeverDeletesEarly(t *testing.T) {
	// Criterion 9: setting backup:false keeps existing snapshots until their creation-time floor expires.
	base := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
	origPolicy := CopiesPolicy{Daily: int32Ptr(7)}
	snaps := []SnapshotRecord{
		{
			ID:          "snap-old",
			CreatedAt:   base,
			Policy:      origPolicy,
			RetainUntil: RetainUntil(base, origPolicy), // 2026-12-27 02:00
		},
		{
			ID:          "snap-new",
			CreatedAt:   base.Add(5 * 24 * time.Hour),
			Policy:      origPolicy,
			RetainUntil: RetainUntil(base.Add(5*24*time.Hour), origPolicy), // 2027-01-01 02:00
		},
	}

	// On 2026-12-26: both are still within their 7-day floor.
	keep, forget := SelectForgettable(snaps, false, CopiesPolicy{}, base.Add(6*24*time.Hour))
	if len(forget) != 0 || len(keep) != 2 {
		t.Fatalf("backup:false on day 6: keep=%v forget=%v, want all kept", keep, forget)
	}
}

func TestSelectForgettable_ExpiresOldSnapshotsPastBothPolicies(t *testing.T) {
	base := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	policy := CopiesPolicy{Daily: int32Ptr(3)}
	var snaps []SnapshotRecord
	for i := 0; i < 6; i++ {
		created := base.Add(time.Duration(i) * 24 * time.Hour)
		snaps = append(snaps, SnapshotRecord{
			ID:          "snap-" + created.Format("20060102"),
			CreatedAt:   created,
			Policy:      policy,
			RetainUntil: RetainUntil(created, policy),
		})
	}

	// Evaluate on day 10 (all RetainUntil floors have passed; bucket policy keeps newest 3).
	now := base.Add(10 * 24 * time.Hour)
	keep, forget := SelectForgettable(snaps, true, policy, now)
	if len(keep) != 3 {
		t.Fatalf("keep = %v, want 3 newest", keep)
	}
	wantForget := []string{"snap-20261203", "snap-20261202", "snap-20261201"}
	slices.Sort(forget)
	slices.Sort(wantForget)
	if !slices.Equal(forget, wantForget) {
		t.Fatalf("forget = %v, want %v", forget, wantForget)
	}
}
