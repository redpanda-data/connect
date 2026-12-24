// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/benchmarking/aws/seeders/ratelog"
)

func TestParseWorkloadRate(t *testing.T) {
	r, e, ok := parseWorkloadRate("workload: achieved_rows_per_sec=16234 target_rows_per_sec=150000 elapsed_s=130")
	require.True(t, ok)
	require.InDelta(t, 16234, r, 0)
	require.Equal(t, 130*time.Second, e)

	for _, line := range []string{
		"workload summary: achieved_rows_per_sec=10500 target_rows_per_sec=150000 rows=1 elapsed_s=2",
		"workload: achieved_rows_per_sec=16234 target_rows_per_sec=150000",
		"seeded 10 rows into orders in 1s",
		"",
	} {
		_, _, ok := parseWorkloadRate(line)
		require.False(t, ok, line)
	}
}

// The runner must parse exactly what the seeders print.
func TestParseWorkloadRateReadsTheSeederLine(t *testing.T) {
	var buf bytes.Buffer
	start := time.Unix(1000, 0)
	r := ratelog.New(&buf, 150000, start)
	r.Add(162000)
	r.Report(start.Add(10 * time.Second))

	rate, e, ok := parseWorkloadRate(strings.TrimSpace(buf.String()))
	require.True(t, ok, buf.String())
	require.InDelta(t, 16200, rate, 0)
	require.Equal(t, 10*time.Second, e)
}

func TestWorkloadRatesMedianSkipsWarmup(t *testing.T) {
	var w workloadRates
	w.observe("workload: achieved_rows_per_sec=150000 target_rows_per_sec=150000 elapsed_s=10") // warmup
	w.observe("workload: achieved_rows_per_sec=16000 target_rows_per_sec=150000 elapsed_s=130")
	w.observe("noise")
	w.observe("workload: achieved_rows_per_sec=17000 target_rows_per_sec=150000 elapsed_s=140")
	w.observe("workload: achieved_rows_per_sec=15000 target_rows_per_sec=150000 elapsed_s=150")

	med, ok := w.median(120 * time.Second)
	require.True(t, ok)
	require.InDelta(t, 16000, med, 0)

	_, ok = w.median(200 * time.Second)
	require.False(t, ok, "no samples after the warmup")
}
