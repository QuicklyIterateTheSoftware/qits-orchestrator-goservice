// Package schedule implements the daily cron schedules (gc, scan, sbom-check)
// and the trailing-edge deployment-active debounce trigger for gc.
package schedule

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// CronSpec represents a parsed 5-field (standard) or 6-field (Quartz seconds-first) cron schedule.
type CronSpec struct {
	seconds  [60]bool
	minutes  [60]bool
	hours    [24]bool
	dom      [32]bool
	months   [13]bool
	dow      [7]bool
	domWild  bool
	dowWild  bool
	location *time.Location
}

// ParseCron parses a 5-field ("30 0 * * *") or 6-field Quartz ("0 0 3 * * ?") cron expression.
func ParseCron(expr, tz string) (*CronSpec, error) {
	loc := time.UTC
	if strings.TrimSpace(tz) != "" {
		l, err := time.LoadLocation(strings.TrimSpace(tz))
		if err != nil {
			return nil, fmt.Errorf("load timezone %q: %w", tz, err)
		}
		loc = l
	}
	fields := strings.Fields(expr)
	var secField, minField, hourField, domField, monField, dowField string
	switch len(fields) {
	case 5:
		secField = "0"
		minField, hourField, domField, monField, dowField = fields[0], fields[1], fields[2], fields[3], fields[4]
	case 6:
		secField, minField, hourField, domField, monField, dowField = fields[0], fields[1], fields[2], fields[3], fields[4], fields[5]
	default:
		return nil, fmt.Errorf("cron %q must have 5 or 6 fields", expr)
	}
	spec := &CronSpec{
		domWild:  domField == "*" || domField == "?",
		dowWild:  dowField == "*" || dowField == "?",
		location: loc,
	}
	if err := parseCronField(secField, 0, 59, spec.seconds[:]); err != nil {
		return nil, fmt.Errorf("cron seconds %q: %w", secField, err)
	}
	if err := parseCronField(minField, 0, 59, spec.minutes[:]); err != nil {
		return nil, fmt.Errorf("cron minutes %q: %w", minField, err)
	}
	if err := parseCronField(hourField, 0, 23, spec.hours[:]); err != nil {
		return nil, fmt.Errorf("cron hours %q: %w", hourField, err)
	}
	if err := parseCronField(domField, 1, 31, spec.dom[:]); err != nil {
		return nil, fmt.Errorf("cron day-of-month %q: %w", domField, err)
	}
	if err := parseCronField(monField, 1, 12, spec.months[:]); err != nil {
		return nil, fmt.Errorf("cron month %q: %w", monField, err)
	}
	if err := parseCronField(dowField, 0, 6, spec.dow[:]); err != nil {
		return nil, fmt.Errorf("cron day-of-week %q: %w", dowField, err)
	}
	return spec, nil
}

func parseCronField(field string, minVal, maxVal int, dst []bool) error {
	if field == "*" || field == "?" {
		for i := minVal; i <= maxVal; i++ {
			dst[i] = true
		}
		return nil
	}
	for _, part := range strings.Split(field, ",") {
		step := 1
		rangePart := part
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			var err error
			step, err = strconv.Atoi(part[idx+1:])
			if err != nil || step <= 0 {
				return fmt.Errorf("invalid step in %q", part)
			}
			rangePart = part[:idx]
		}
		var lo, hi int
		if rangePart == "*" || rangePart == "?" {
			lo, hi = minVal, maxVal
		} else if idx := strings.IndexByte(rangePart, '-'); idx >= 0 {
			var err error
			lo, err = strconv.Atoi(rangePart[:idx])
			if err != nil {
				return fmt.Errorf("invalid range start in %q", part)
			}
			hi, err = strconv.Atoi(rangePart[idx+1:])
			if err != nil {
				return fmt.Errorf("invalid range end in %q", part)
			}
		} else {
			var err error
			lo, err = strconv.Atoi(rangePart)
			if err != nil {
				return fmt.Errorf("invalid value %q", part)
			}
			hi = lo
		}
		if lo == 7 && maxVal == 6 {
			lo, hi = 0, 0
		}
		if lo < minVal || hi > maxVal || lo > hi {
			return fmt.Errorf("value out of range [%d..%d] in %q", minVal, maxVal, part)
		}
		for v := lo; v <= hi; v += step {
			dst[v] = true
		}
	}
	return nil
}

// Next returns the next instant strictly after from that matches the cron spec.
func (c *CronSpec) Next(from time.Time) time.Time {
	t := from.In(c.location).Truncate(time.Second).Add(time.Second)
	limit := t.Add(4 * 366 * 24 * time.Hour)
	for !t.After(limit) {
		if !c.months[int(t.Month())] {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, c.location)
			continue
		}
		domMatch := c.dom[t.Day()]
		dowMatch := c.dow[int(t.Weekday())]
		dayOK := false
		switch {
		case c.domWild && c.dowWild:
			dayOK = true
		case c.domWild:
			dayOK = dowMatch
		case c.dowWild:
			dayOK = domMatch
		default:
			dayOK = domMatch || dowMatch
		}
		if !dayOK {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, c.location)
			continue
		}
		if !c.hours[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, c.location)
			continue
		}
		if !c.minutes[t.Minute()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute()+1, 0, 0, c.location)
			continue
		}
		if !c.seconds[t.Second()] {
			t = t.Add(time.Second)
			continue
		}
		return t
	}
	return time.Time{}
}

// RunCron loops until ctx is cancelled, invoking fn on each tick with concurrent-execution SKIP.
func RunCron(ctx context.Context, name string, spec *CronSpec, fn func(context.Context), log *slog.Logger) {
	var running atomic.Bool
	for {
		now := time.Now()
		next := spec.Next(now)
		if next.IsZero() {
			if log != nil {
				log.Warn("cron schedule has no next fire time", "name", name)
			}
			return
		}
		wait := time.Until(next)
		if wait < 0 {
			wait = 0
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if !running.CompareAndSwap(false, true) {
				if log != nil {
					log.Info("cron schedule skipped: previous invocation still running", "name", name)
				}
				continue
			}
			go func() {
				defer running.Store(false)
				fn(ctx)
			}()
		}
	}
}
