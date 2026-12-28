// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"
)

// workloadRateRe matches the periodic line a CDC seeder's workload prints
// (seeders/ratelog), not its closing summary line.
var workloadRateRe = regexp.MustCompile(`^workload: achieved_rows_per_sec=([0-9.]+) target_rows_per_sec=[0-9]+ elapsed_s=([0-9.]+)$`)

// parseWorkloadRate returns the achieved rows/s on a workload rate line and
// how far into the workload it was reported.
func parseWorkloadRate(line string) (rate float64, elapsed time.Duration, ok bool) {
	m := workloadRateRe.FindStringSubmatch(line)
	if m == nil {
		return 0, 0, false
	}
	r, err1 := strconv.ParseFloat(m[1], 64)
	e, err2 := strconv.ParseFloat(m[2], 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return r, time.Duration(e * float64(time.Second)), true
}

// workloadRates collects one point's achieved-rate lines from the load
// host. The writer paces itself with a ticker that drops overrun ticks, so
// it can fall far short of write_rate_per_sec without an error; these lines
// are how a point is judged against what the source was really offered.
type workloadRates struct {
	mu      sync.Mutex
	samples []workloadRateSample
}

type workloadRateSample struct {
	elapsed time.Duration
	rate    float64
}

// observe records line if it is a rate line. Each line carries the
// writer's own elapsed time, so the warmup is cut on the load host's clock,
// however the SSM polling bunches lines up on the way here.
func (w *workloadRates) observe(line string) {
	r, e, ok := parseWorkloadRate(line)
	if !ok {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.samples = append(w.samples, workloadRateSample{elapsed: e, rate: r})
}

// median is the median achieved rate over the intervals that ended after
// warmup; false when there are none.
func (w *workloadRates) median(warmup time.Duration) (float64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var rs []float64
	for _, s := range w.samples {
		if s.elapsed > warmup {
			rs = append(rs, s.rate)
		}
	}
	if len(rs) == 0 {
		return 0, false
	}
	sort.Float64s(rs)
	if n := len(rs); n%2 == 0 {
		return (rs[n/2-1] + rs[n/2]) / 2, true
	}
	return rs[len(rs)/2], true
}
