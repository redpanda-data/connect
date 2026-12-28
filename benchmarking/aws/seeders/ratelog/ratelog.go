// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

// Package ratelog reports the write rate a CDC seeder's workload actually
// reaches. The workload paces itself with a ticker, and a Go ticker drops the
// ticks an Exec overran, so a writer that can't keep up falls short of its
// target without any error. These lines are the only record of that: the
// runner reads them from the load host's output (see the runner's
// parseWorkloadRate) and judges a point against what was written, not
// what was asked for.
package ratelog

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Interval is how often Run reports the achieved rate on a workload of up
// to maxLines intervals; longer workloads report less often (IntervalFor).
const Interval = 10 * time.Second

// maxLines caps the rate lines a workload prints. The runner reads them
// through SSM, which returns only the first 24,000 characters of stdout,
// and a line is under 100 characters.
const maxLines = 200

// IntervalFor is how often a workload of duration d reports, so that it
// prints at most maxLines rate lines.
func IntervalFor(d time.Duration) time.Duration {
	if iv := (d + maxLines - 1) / maxLines; iv > Interval {
		return iv.Round(time.Second) + time.Second
	}
	return Interval
}

// Reporter counts the rows a workload writes and reports its rate.
type Reporter struct {
	rows   atomic.Int64
	target int
	start  time.Time

	mu       sync.Mutex
	w        io.Writer
	lastRows int64
	lastAt   time.Time
}

// New returns a Reporter for a workload targeting target rows/s that
// started at start.
func New(w io.Writer, target int, start time.Time) *Reporter {
	return &Reporter{w: w, target: target, start: start, lastAt: start}
}

// Add records n rows written.
func (r *Reporter) Add(n int) { r.rows.Add(int64(n)) }

// Run reports the rate every interval until ctx is done.
func (r *Reporter) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			r.Report(now)
		}
	}
}

// Report writes the rate since the previous report.
func (r *Reporter) Report(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	secs := now.Sub(r.lastAt).Seconds()
	if secs <= 0 {
		return
	}
	rows := r.rows.Load()
	fmt.Fprintf(r.w, "workload: achieved_rows_per_sec=%.0f target_rows_per_sec=%d elapsed_s=%.0f\n",
		float64(rows-r.lastRows)/secs, r.target, now.Sub(r.start).Seconds())
	r.lastRows, r.lastAt = rows, now
}

// Summary writes the rate over the whole workload.
func (r *Reporter) Summary(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rows := r.rows.Load()
	secs := now.Sub(r.start).Seconds()
	rate := 0.0
	if secs > 0 {
		rate = float64(rows) / secs
	}
	fmt.Fprintf(r.w, "workload summary: achieved_rows_per_sec=%.0f target_rows_per_sec=%d rows=%d elapsed_s=%.0f\n",
		rate, r.target, rows, secs)
}
