// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package ratelog

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReporterReportsRateOverEachInterval(t *testing.T) {
	var buf bytes.Buffer
	start := time.Unix(1000, 0)
	r := New(&buf, 150000, start)

	r.Add(80000)
	r.Add(80000)
	r.Report(start.Add(10 * time.Second))
	r.Add(50000)
	r.Report(start.Add(20 * time.Second))
	r.Summary(start.Add(20 * time.Second))

	require.Equal(t,
		"workload: achieved_rows_per_sec=16000 target_rows_per_sec=150000 elapsed_s=10\n"+
			"workload: achieved_rows_per_sec=5000 target_rows_per_sec=150000 elapsed_s=20\n"+
			"workload summary: achieved_rows_per_sec=10500 target_rows_per_sec=150000 rows=210000 elapsed_s=20\n",
		buf.String())
}

func TestReporterSkipsAnEmptyInterval(t *testing.T) {
	var buf bytes.Buffer
	start := time.Unix(1000, 0)
	r := New(&buf, 10, start)
	r.Report(start)
	require.Empty(t, buf.String())
}

// SSM returns only the first 24,000 characters of a command's stdout, so a
// long workload must space its lines out to stay under that.
func TestIntervalForKeepsLongWorkloadsUnderTheSSMLimit(t *testing.T) {
	require.Equal(t, 10*time.Second, IntervalFor(17*time.Minute))
	for _, d := range []time.Duration{17 * time.Minute, time.Hour, 2 * time.Hour, 24 * time.Hour} {
		iv := IntervalFor(d)
		var buf bytes.Buffer
		start := time.Unix(0, 0)
		r := New(&buf, 150000, start)
		for at := iv; at <= d; at += iv {
			r.Add(1_500_000_000)
			r.Report(start.Add(at))
		}
		r.Summary(start.Add(d))
		require.Less(t, buf.Len(), 24000, "%s at %s", d, iv)
	}
}
