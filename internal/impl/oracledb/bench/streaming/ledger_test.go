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
	line := func(r row, pad, op string) []byte {
		return fmt.Appendf(nil, `{"id":"%d","pad":%q,"op":%q}`, r.id, pad, op)
	}

	good, early, twice, lost := l.newRow(groupSingle), l.newRow(groupHeld), l.newRow(groupSingle), l.newRow(groupSingle)
	truncated, updated, rolledBack := l.newRow(groupSingle), l.newRow(groupSingle), l.newRow(groupHeld)

	// A row can arrive before the COMMIT call returns.
	l.deliver(time.Now(), line(early, early.pad, "insert"))
	l.commit(good, early, twice, lost, truncated, updated)
	assert.Equal(t, 5, l.pending())

	l.deliver(time.Now(), line(good, good.pad, "insert"))
	l.deliver(time.Now(), line(twice, twice.pad, "insert"))
	l.deliver(time.Now(), line(twice, twice.pad, "insert"))
	l.deliver(time.Now(), line(truncated, "", "insert"))
	l.deliver(time.Now(), line(updated, updated.pad, "update"))
	l.deliver(time.Now(), line(rolledBack, rolledBack.pad, "insert"))
	l.deliver(time.Now(), []byte(`{"id":null}`))
	assert.Equal(t, 1, l.pending())

	m := l.report(from, time.Now())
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
}
