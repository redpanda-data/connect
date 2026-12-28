// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeConnect is a binary that logs what Connect logs when it starts to
// stream, and runs until it gets a SIGTERM.
const fakeConnect = `#!/bin/sh
trap 'exit 0' TERM
echo "GOMAXPROCS=$GOMAXPROCS"
echo "Starting streaming change events"
echo "level=debug Executing LogMiner query with SCN range (scn=10 to 30)" >&2
while :; do sleep 0.05; done
`

func TestStartConnect(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "connect")
	require.NoError(t, os.WriteFile(bin, []byte(fakeConnect), 0o755))
	t.Setenv("BENCH_CONNECT_BIN", bin)
	t.Setenv("BENCH_CORES", "3")

	c, err := startConnect(t.Context(), dir, newLedger())
	require.NoError(t, err)
	defer c.kill()
	require.NoError(t, c.stop())

	log, err := os.ReadFile(filepath.Join(dir, "connect.log"))
	require.NoError(t, err)
	assert.Contains(t, string(log), "GOMAXPROCS=3")
	require.Len(t, c.windows, 1)
	assert.Equal(t, uint64(10), c.windows[0].from)
	assert.Equal(t, uint64(30), c.windows[0].to)
}

// The bench helper warns about metrics that are not valid JSON, which is how
// a run that did not finish differs from one without metrics.
func TestUnfinishedRunLeavesEmptyMetrics(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("BENCH_OUT_DIR", dir)
	t.Setenv("BENCH_CONNECT_BIN", filepath.Join(dir, "missing"))

	require.Error(t, run(t.Context(), "stream-steady", 0, 0))
	raw, err := os.ReadFile(filepath.Join(dir, "metrics.json"))
	require.NoError(t, err)
	assert.Empty(t, raw)
}
