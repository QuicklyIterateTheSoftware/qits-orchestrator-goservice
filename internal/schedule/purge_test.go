package schedule

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

type purgerFunc func(context.Context, config.KeepConfig, time.Time) (store.Purged, error)

func (f purgerFunc) Purge(ctx context.Context, keep config.KeepConfig, now time.Time) (store.Purged, error) {
	return f(ctx, keep, now)
}

func TestRunPurgePassesAMinuteAfterTheStartAndThenHourlyUntilTheStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(context.Background())
		start, keep := time.Now(), config.ShippedDefaults("").Keep
		var passes []time.Duration
		done := make(chan struct{})
		go func() {
			defer close(done)
			RunPurge(ctx, keep, purgerFunc(func(_ context.Context, got config.KeepConfig, now time.Time) (store.Purged, error) {
				if got != keep || !now.Equal(time.Now()) {
					t.Errorf("purge with %+v at %v", got, now)
				}
				passes = append(passes, now.Sub(start))
				return store.Purged{}, errors.New("an error does not end it")
			}), slog.New(slog.DiscardHandler))
		}()
		time.Sleep(2*time.Hour + 2*time.Minute)
		stop()
		<-done
		if want := []time.Duration{time.Minute, 61 * time.Minute, 121 * time.Minute}; !slices.Equal(passes, want) {
			t.Fatalf("passes at %v, want %v", passes, want)
		}
	})
}

func TestRunPurgeOnceLogsOnlyWhatItDidOrCouldNot(t *testing.T) {
	stopped, stop := context.WithCancel(context.Background())
	stop()
	broken := errors.New("no database")
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		purged store.Purged
		err    error
		want   []string
	}{
		{"nothing old", context.Background(), store.Purged{}, nil, nil},
		{"something old", context.Background(), store.Purged{Bodies: 7, Runs: 2}, nil, []string{"level=INFO", "runs=2", "stepsWithoutBodies=7"}},
		{"failed at once", context.Background(), store.Purged{}, broken, []string{"level=WARN", "no database"}},
		{"failed half way", context.Background(), store.Purged{Bodies: 7}, broken, []string{"level=INFO", "stepsWithoutBodies=7", "level=WARN"}},
		{"stopped", stopped, store.Purged{}, context.Canceled, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			RunPurgeOnce(tc.ctx, config.KeepConfig{}, purgerFunc(func(context.Context, config.KeepConfig, time.Time) (store.Purged, error) {
				return tc.purged, tc.err
			}), slog.New(slog.NewTextHandler(&out, nil)))
			for _, w := range tc.want {
				if !strings.Contains(out.String(), w) {
					t.Errorf("log %q lacks %q", out.String(), w)
				}
			}
			if got, want := strings.Count(out.String(), "level="), strings.Count(strings.Join(tc.want, " "), "level="); got != want {
				t.Errorf("%d lines, want %d: %s", got, want, out.String())
			}
		})
	}
}
