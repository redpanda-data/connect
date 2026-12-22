// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// TestSkipNonLOBReplayPlan checks which open transactions planLOBReplay selects
// with and without SetSkipNonLOBReplay, and that LOB state latches re-mining on.
func TestSkipNonLOBReplayPlan(t *testing.T) {
	const position = uint64(500)
	plain := planTxn{id: "1.1.1", start: 100, events: 2}
	eventless := planTxn{id: "1.1.2", start: 110}
	lobTxn := planTxn{id: "1.1.3", start: 120, events: 1, lob: true}

	tests := []struct {
		name string
		skip bool
		txns []planTxn

		wantTxns     map[sqlredo.TransactionID]struct{}
		wantSkipFlag bool // value of the flag after the plan
	}{
		{
			name: "skip: open transaction with events is not re-mined",
			skip: true, txns: []planTxn{plain},
			wantTxns: nil, wantSkipFlag: true,
		},
		{
			name: "skip: eventless open transaction is not re-mined",
			skip: true, txns: []planTxn{eventless},
			wantTxns: nil, wantSkipFlag: true,
		},
		{
			name: "skip: plain and eventless transactions together are not re-mined",
			skip: true, txns: []planTxn{plain, eventless},
			wantTxns: nil, wantSkipFlag: true,
		},
		{
			name: "no skip: open transaction with events is re-mined",
			skip: false, txns: []planTxn{plain},
			wantTxns: ids("1.1.1"),
		},
		{
			name: "no skip: eventless open transaction is re-mined",
			skip: false, txns: []planTxn{eventless},
			wantTxns: ids("1.1.2"),
		},
		{
			name: "skip: LOB state clears the flag and re-mines every open transaction",
			skip: true, txns: []planTxn{plain, eventless, lobTxn},
			wantTxns: ids("1.1.1", "1.1.2", "1.1.3"), wantSkipFlag: false,
		},
		{
			name: "skip: a LOB transaction alone is re-mined and clears the flag",
			skip: true, txns: []planTxn{lobTxn},
			wantTxns: ids("1.1.3"), wantSkipFlag: false,
		},
		{
			name: "no skip: LOB transaction with the others is unchanged",
			skip: false, txns: []planTxn{plain, eventless, lobTxn},
			wantTxns: ids("1.1.1", "1.1.2", "1.1.3"),
		},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, test := range tests {
			t.Run(cacheName+"/"+test.name, func(t *testing.T) {
				lm, _, _ := newMinerWithCache(t, newCache(0), true)
				openPlanTxns(t, lm, test.txns...)
				lm.currentSCN = position
				lm.SetSkipNonLOBReplay(test.skip)

				replay, err := lm.planLOBReplay(t.Context())
				require.NoError(t, err)
				if test.wantTxns == nil {
					assert.Nil(t, replay)
					assert.Nil(t, lm.lobReplay, "nothing is recorded as in flight")
				} else {
					require.NotNil(t, replay)
					assert.Equal(t, test.wantTxns, replay.txns)
				}
				assert.Equal(t, test.wantSkipFlag, lm.skipNonLOBReplay.Load())
			})
		}
	}
}

// TestSkipNonLOBReplayKeepsOpenTransactions checks that a skipped transaction
// keeps its buffered events and its place in the cache.
func TestSkipNonLOBReplayKeepsOpenTransactions(t *testing.T) {
	ctx := t.Context()
	lm, _, cache := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
	openPlanTxns(t, lm, planTxn{id: "1.1.1", start: 100, events: 2}, planTxn{id: "1.1.2", start: 110})
	lm.currentSCN = 500
	lm.SetSkipNonLOBReplay(true)

	replay, err := lm.planLOBReplay(ctx)
	require.NoError(t, err)
	assert.Nil(t, replay)

	txn, err := cache.GetTransaction(ctx, "1.1.1")
	require.NoError(t, err)
	require.NotNil(t, txn, "it is not reset")
	assert.Len(t, txn.Events, 2)
	assert.Contains(t, eventlessOf(cache), sqlredo.TransactionID("1.1.2"), "the eventless transaction stays registered")
}

// TestSkipNonLOBReplayLatch checks that once LOB state is seen, re-mining stays
// on in later plans even though no LOB transaction remains.
func TestSkipNonLOBReplayLatch(t *testing.T) {
	ctx := t.Context()
	lm, _, cache := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
	openPlanTxns(t, lm,
		planTxn{id: "1.1.1", start: 100, events: 1},
		planTxn{id: "1.1.2", start: 110},
		planTxn{id: "1.1.3", start: 120, events: 1, lob: true},
	)
	lm.currentSCN = 500
	lm.SetSkipNonLOBReplay(true)

	replay, err := lm.planLOBReplay(ctx)
	require.NoError(t, err)
	require.NotNil(t, replay)
	assert.Equal(t, ids("1.1.1", "1.1.2", "1.1.3"), replay.txns)
	assert.False(t, lm.skipNonLOBReplay.Load())

	// The window completes and the LOB transaction commits. Only plain
	// transactions are left.
	lm.lobReplay = nil
	require.NoError(t, cache.RollbackTransaction(ctx, "1.1.3"))
	delete(lm.lobStates, "1.1.3")
	delete(lm.pendingLOBWrites, "1.1.3")
	openPlanTxns(t, lm,
		planTxn{id: "1.1.1", start: 100, events: 1},
		planTxn{id: "1.1.2", start: 110},
	)
	lm.currentSCN = 600

	replay, err = lm.planLOBReplay(ctx)
	require.NoError(t, err)
	require.NotNil(t, replay, "plain transactions are re-mined from now on")
	assert.Equal(t, ids("1.1.1", "1.1.2"), replay.txns)
	assert.Zero(t, replay.lobTxnCount())
}

// TestSkipNonLOBReplayCarriedOver checks that a replay left over from a failed
// window is still honoured while the flag is set, and that plain transactions
// are not added to it.
func TestSkipNonLOBReplayCarriedOver(t *testing.T) {
	ctx := t.Context()
	lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
	openPlanTxns(t, lm, planTxn{id: "1.1.9", start: 300, events: 1})
	lm.currentSCN = 150
	lm.lobReplay = &lobReplay{
		txns:         ids("carried"),
		fromSCN:      10,
		processedSCN: 100,
	}
	lm.SetSkipNonLOBReplay(true)

	replay, err := lm.planLOBReplay(ctx)
	require.NoError(t, err)
	require.NotNil(t, replay)
	assert.Equal(t, ids("carried"), replay.txns, "the carried transaction stays, the open plain one is not added")
	assert.Equal(t, uint64(10), replay.fromSCN)
	assert.Equal(t, uint64(150), replay.processedSCN)
	assert.True(t, lm.skipNonLOBReplay.Load(), "a carried-over transaction is not LOB evidence")
}

// TestResumeNonLOBReplay checks the one-way switch and its logging.
func TestResumeNonLOBReplay(t *testing.T) {
	const logPart = "re-mined at window boundaries from now on"
	newMiner := func(t *testing.T) (*LogMiner, *logRecorder) {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		rec := &logRecorder{}
		lm.log = rec.logger()
		return lm, rec
	}

	t.Run("no-op when the flag was never set", func(t *testing.T) {
		lm, rec := newMiner(t)
		lm.ResumeNonLOBReplay("because")
		assert.False(t, lm.skipNonLOBReplay.Load())
		assert.Empty(t, rec.lines(slog.LevelInfo, logPart))
	})

	t.Run("flips once and logs the reason once", func(t *testing.T) {
		lm, rec := newMiner(t)
		lm.SetSkipNonLOBReplay(true)
		require.True(t, lm.skipNonLOBReplay.Load())

		lm.ResumeNonLOBReplay("first reason")
		lm.ResumeNonLOBReplay("second reason")
		lm.ResumeNonLOBReplay("third reason")

		assert.False(t, lm.skipNonLOBReplay.Load())
		lines := rec.lines(slog.LevelInfo, logPart)
		require.Len(t, lines, 1)
		assert.Contains(t, lines[0], "first reason")
	})

	t.Run("set again after resume skips again and logs again", func(t *testing.T) {
		lm, rec := newMiner(t)
		lm.SetSkipNonLOBReplay(true)
		lm.ResumeNonLOBReplay("one")
		lm.SetSkipNonLOBReplay(true)
		lm.ResumeNonLOBReplay("two")
		assert.Len(t, rec.lines(slog.LevelInfo, logPart), 2)
	})

	t.Run("concurrent callers log once", func(t *testing.T) {
		lm, rec := newMiner(t)
		lm.SetSkipNonLOBReplay(true)
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				lm.ResumeNonLOBReplay("racing")
				_ = lm.skipNonLOBReplay.Load()
			})
		}
		wg.Wait()
		assert.False(t, lm.skipNonLOBReplay.Load())
		assert.Len(t, rec.lines(slog.LevelInfo, logPart), 1)
	})
}

func TestReplayCycleLogReportsLOBTables(t *testing.T) {
	lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
	rec := &logRecorder{}
	lm.log = rec.logger()

	lm.SetSkipNonLOBReplay(true)
	lm.logReplayCycle(nil, 1000)
	lm.ResumeNonLOBReplay("test")
	lm.logReplayCycle(nil, 1000)

	lines := rec.cycleLines()
	require.Len(t, lines, 2)
	assert.True(t, strings.HasSuffix(lines[0], " lob_tables=false"), lines[0])
	assert.True(t, strings.HasSuffix(lines[1], " lob_tables=true"), lines[1])
}
