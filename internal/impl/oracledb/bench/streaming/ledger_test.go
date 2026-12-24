// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLedgerCountsEveryKindOfError(t *testing.T) {
	l := newLedger()
	from := time.Now()
	line := func(id int64, pad, op string) []byte {
		return fmt.Appendf(nil, `{"id":"%d","pad":%q,"op":%q}`, id, pad, op)
	}
	const (
		good = iota + 1
		early
		twice
		lost
		truncated
		updated
		rolledBack
	)

	// A row can arrive before the COMMIT call returns.
	l.deliver(time.Now(), line(early, padFor(early), "insert"))
	l.commit(held, early)
	l.commit(single, good, twice, lost, truncated, updated)
	assert.Equal(t, 5, l.pending())

	l.deliver(time.Now(), line(good, padFor(good), "insert"))
	l.deliver(time.Now(), line(twice, padFor(twice), "insert"))
	l.deliver(time.Now(), line(twice, padFor(twice), "insert"))
	l.deliver(time.Now(), line(truncated, "", "insert"))
	l.deliver(time.Now(), line(updated, padFor(updated), "update"))
	l.deliver(time.Now(), line(rolledBack, padFor(rolledBack), "insert"))
	l.deliver(time.Now(), []byte(`{"id":null}`))
	assert.Equal(t, 1, l.pending())

	to := time.Now()
	m := l.report(from, to)
	assert.Equal(t, correctness{
		Committed:    6,
		Delivered:    5,
		Lost:         1,
		Wrong:        2,
		NotCommitted: 1,
		Duplicates:   1,
		Unreadable:   1,
	}, m.Correctness)
	assert.Equal(t, 4, m.Performance.Latency.Rows)
	assert.Equal(t, 1, m.Performance.HeldLatency.Rows)
	// The lost row counts in the load that the writer reached.
	assert.InEpsilon(t, 5/to.Sub(from).Seconds(), m.Performance.Load.RowsPerSec, 1e-9)
}
