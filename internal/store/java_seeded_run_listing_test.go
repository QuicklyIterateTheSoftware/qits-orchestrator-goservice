package store_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// Ported from SeededRunListingTest (qits-2733): a run seeded at a fixed,
// long-past instant stays on the first page of a kind's listing even once the
// kind has more runs than the page holds, because the provider states forget
// the kind's other runs before seeding it.
func TestJavaSeededRunStaysListedBehindNewerRuns(t *testing.T) {
	const (
		pageSize   = 20 // GET /processes/{kind}/runs' default limit (server.defaultLimit)
		runsToOpen = pageSize + 1
	)
	seededAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, kind := range []string{gc.Kind, scan.Kind, sbomcheck.Kind} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			s, _ := newStore(t)
			openAndCloseOverflowRuns := func() {
				t.Helper()
				for i := 0; i < runsToOpen; i++ {
					now := time.Now()
					id, err := s.Open(ctx, kind, process.TriggerScheduled, false, nil, now)
					if err != nil {
						t.Fatal(err)
					}
					if err := s.Close(ctx, id, process.StatusSucceeded, fmt.Sprintf("overflow run %d for qits-2733", i), now); err != nil {
						t.Fatal(err)
					}
				}
			}
			seed := func() string {
				t.Helper()
				id, err := s.Open(ctx, kind, process.TriggerManual, true, nil, seededAt)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.Close(ctx, id, process.StatusSucceeded, "seeded", seededAt.Add(time.Minute)); err != nil {
					t.Fatal(err)
				}
				return id
			}
			listed := func(id string) bool {
				t.Helper()
				runs, err := s.ListRuns(ctx, kind, pageSize)
				if err != nil {
					t.Fatal(err)
				}
				return slices.ContainsFunc(runs, func(r store.OpRun) bool { return r.ID == id })
			}

			// Without forgetting, the seeded run falls off the first page: the
			// failure the provider states guard against.
			openAndCloseOverflowRuns()
			if unforgotten := seed(); listed(unforgotten) {
				t.Fatalf("a long-past run was listed behind %d newer ones; the page is not bounded", runsToOpen)
			}

			// What the provider state does: forget the kind, then seed.
			openAndCloseOverflowRuns()
			if err := s.ForgetRuns(ctx, kind); err != nil {
				t.Fatal(err)
			}
			if seeded := seed(); !listed(seeded) {
				t.Fatalf("the seeded %s run is missing from the first page", kind)
			}
		})
	}
}
