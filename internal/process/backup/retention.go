package backup

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// SnapshotRecord is the metadata needed to evaluate safe retention for one restic snapshot.
type SnapshotRecord struct {
	ID          string
	RunID       string
	ProjectSlug string
	Component   string
	Kind        string
	ItemName    string
	CreatedAt   time.Time
	Policy      CopiesPolicy
	RetainUntil time.Time
}

// RetainUntil computes the immutable creation-time retention floor for a snapshot created at createdAt.
// Lowering copies or setting backup:false later in backup.yml never deletes this snapshot before
// RetainUntil (qits-6000 criterion 9).
func RetainUntil(createdAt time.Time, policy CopiesPolicy) time.Time {
	createdAt = createdAt.UTC()
	var maxDur time.Duration
	if policy.Daily != nil && *policy.Daily > 0 {
		if d := time.Duration(*policy.Daily) * 24 * time.Hour; d > maxDur {
			maxDur = d
		}
	}
	if policy.Weekly != nil && *policy.Weekly > 0 {
		if d := time.Duration(*policy.Weekly) * 7 * 24 * time.Hour; d > maxDur {
			maxDur = d
		}
	}
	if policy.Monthly != nil && *policy.Monthly > 0 {
		if d := time.Duration(*policy.Monthly) * 31 * 24 * time.Hour; d > maxDur {
			maxDur = d
		}
	}
	if policy.Yearly != nil && *policy.Yearly > 0 {
		if d := time.Duration(*policy.Yearly) * 366 * 24 * time.Hour; d > maxDur {
			maxDur = d
		}
	}
	if maxDur == 0 {
		return createdAt
	}
	return createdAt.Add(maxDur)
}

// ParsePolicyTag parses a restic policy tag ("d7-w4-m0-y0") back into a CopiesPolicy.
func ParsePolicyTag(raw string) (CopiesPolicy, bool) {
	parts := strings.Split(strings.TrimPrefix(raw, "policy:"), "-")
	if len(parts) != 4 {
		return CopiesPolicy{}, false
	}
	parse := func(part string, prefix byte) (*int32, bool) {
		if len(part) < 2 || part[0] != prefix {
			return nil, false
		}
		n, err := strconv.Atoi(part[1:])
		if err != nil || n < 0 {
			return nil, false
		}
		if n == 0 {
			return nil, true
		}
		v := int32(n)
		return &v, true
	}
	d, okD := parse(parts[0], 'd')
	w, okW := parse(parts[1], 'w')
	m, okM := parse(parts[2], 'm')
	y, okY := parse(parts[3], 'y')
	if !okD || !okW || !okM || !okY {
		return CopiesPolicy{}, false
	}
	return CopiesPolicy{Daily: d, Weekly: w, Monthly: m, Yearly: y}, true
}

// SelectForgettable returns the snapshot IDs within one item's snapshot group that are safe to
// forget at time now.
//
// Safe retention (criterion 9): a snapshot is KEPT if ANY of the following holds:
//  1. It is selected by the item's current backup.yml policy (when currentlyBackedUp is true).
//  2. Its immutable creation-time RetainUntil floor is still in the future (RetainUntil > now).
//  3. It is selected by its own creation-time policy evaluated over snapshots of the group.
//
// Only snapshots expired under both current and creation-time policies are returned to forget.
func SelectForgettable(snapshots []SnapshotRecord, currentlyBackedUp bool, currentPolicy CopiesPolicy, now time.Time) (keep, forget []string) {
	if len(snapshots) == 0 {
		return nil, nil
	}
	sorted := append([]SnapshotRecord(nil), snapshots...)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].CreatedAt.Equal(sorted[j].CreatedAt) {
			return sorted[i].CreatedAt.After(sorted[j].CreatedAt)
		}
		return sorted[i].ID < sorted[j].ID
	})

	kept := make(map[string]bool, len(sorted))

	// 1. Current policy keep-set (when still backed up).
	if currentlyBackedUp && !currentPolicy.Empty() {
		for id := range keepByBuckets(sorted, currentPolicy) {
			kept[id] = true
		}
	}

	// 2. Immutable creation-time RetainUntil floor.
	nowUTC := now.UTC()
	for _, s := range sorted {
		if s.RetainUntil.UTC().After(nowUTC) {
			kept[s.ID] = true
		}
	}

	// 3. Immutable creation-time bucket policies (deduplicated by policy tag).
	seenPolicies := make(map[string]bool)
	for _, s := range sorted {
		if s.Policy.Empty() {
			continue
		}
		tag := s.Policy.Tag()
		if seenPolicies[tag] {
			continue
		}
		seenPolicies[tag] = true
		byCreation := keepByBuckets(sorted, s.Policy)
		for _, cand := range sorted {
			if cand.Policy.Tag() == tag && byCreation[cand.ID] {
				kept[cand.ID] = true
			}
		}
	}

	for _, s := range sorted {
		if kept[s.ID] {
			keep = append(keep, s.ID)
		} else {
			forget = append(forget, s.ID)
		}
	}
	return keep, forget
}

// keepByBuckets selects the newest snapshot in each calendar bucket (matching restic forget semantics).
// snapshots MUST already be sorted newest-first.
func keepByBuckets(snapshots []SnapshotRecord, policy CopiesPolicy) map[string]bool {
	keep := make(map[string]bool)
	pick := func(limit *int32, bucket func(time.Time) string) {
		if limit == nil || *limit <= 0 {
			return
		}
		seen := make(map[string]bool, int(*limit))
		for _, s := range snapshots {
			key := bucket(s.CreatedAt.UTC())
			if seen[key] {
				continue
			}
			seen[key] = true
			keep[s.ID] = true
			if len(seen) >= int(*limit) {
				break
			}
		}
	}
	pick(policy.Daily, func(t time.Time) string {
		return t.Format("2006-01-02")
	})
	pick(policy.Weekly, func(t time.Time) string {
		y, w := t.ISOWeek()
		return fmt.Sprintf("%04d-W%02d", y, w)
	})
	pick(policy.Monthly, func(t time.Time) string {
		return t.Format("2006-01")
	})
	pick(policy.Yearly, func(t time.Time) string {
		return t.Format("2006")
	})
	return keep
}
