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
