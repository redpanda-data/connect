// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// forgetCaches returns both transaction caches over one fault environment.
func forgetCaches(t *testing.T) map[string]func() (TransactionCache, *faultEnv) {
	t.Helper()
	return map[string]func() (TransactionCache, *faultEnv){
		"in memory": func() (TransactionCache, *faultEnv) {
			env := newFaultEnv(t)
			return NewInMemoryCache(0, env.res.Metrics(), env.logs.logger()), env
		},
		"connect cache resource": func() (TransactionCache, *faultEnv) {
			env := newFaultEnv(t)
			return env.newCache(0), env
		},
	}
}

// TestForgetEventlessTransaction checks which transactions a cache forgets.
func TestForgetEventlessTransaction(t *testing.T) {
	tests := []struct {
		name string
		// setup opens transaction "a" at SCN 100.
		setup  func(t *testing.T, c TransactionCache)
		forget bool
		// active is the gauge of open transactions after the call.
		active int64
	}{
		{
			name:   "missing",
			setup:  func(*testing.T, TransactionCache) {},
			forget: false,
			active: 0,
		},
		{
			name: "row-less",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(t.Context(), "a", 100))
			},
			forget: true,
			active: 0,
		},
		{
			name: "discarded",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(t.Context(), "a", 100))
				require.NoError(t, c.DiscardTransaction(t.Context(), "a"))
			},
			forget: false,
			active: 0,
		},
		{
			name: "with events",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(t.Context(), "a", 100))
				require.NoError(t, c.AddEvent(t.Context(), "a", 101, testDML))
			},
			forget: false,
			active: 1,
		},
		{
			name: "held in the low watermark",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(t.Context(), "a", 100))
				require.NoError(t, c.IncludeInLowWatermark(t.Context(), "a"))
			},
			forget: false,
			active: 1,
		},
	}
	for _, test := range tests {
		for cacheName, newCache := range forgetCaches(t) {
			t.Run(test.name+"/"+cacheName, func(t *testing.T) {
				ctx := t.Context()
				c, env := newCache()
				test.setup(t, c)
				discardedBefore := c.IsDiscarded("a")
				openBefore := c.OpenTransactions()
				eventlessBefore := eventlessOf(c)
				lowBefore := c.LowWatermarkSCN("")
				eventsBefore := env.eventsGauge()
				keysBefore := len(env.cache.allKeys())
				txnBefore, err := c.GetTransaction(ctx, "a")
				require.NoError(t, err)

				got, err := c.ForgetEventlessTransaction(ctx, "a")
				require.NoError(t, err)
				assert.Equal(t, test.forget, got)
				assert.Equal(t, test.active, env.activeGauge())
				assert.Equal(t, eventsBefore, env.eventsGauge())
				assert.Equal(t, discardedBefore, c.IsDiscarded("a"), "never changes the discarded mark")

				txn, err := c.GetTransaction(ctx, "a")
				require.NoError(t, err)
				if test.forget {
					assert.Nil(t, txn)
					assert.Empty(t, eventlessOf(c))
					assert.Empty(t, c.OpenTransactions())
					assert.Equal(t, uint64(math.MaxUint64), c.LowWatermarkSCN(""))
					assert.False(t, c.IsDiscarded("a"))
					assert.Empty(t, env.keysOf("a"), "no key is left")

					again, err := c.ForgetEventlessTransaction(ctx, "a")
					require.NoError(t, err)
					assert.False(t, again, "it is gone")
					assert.Equal(t, test.active, env.activeGauge())
					return
				}
				assert.Equal(t, txnBefore, txn)
				assert.Equal(t, openBefore, c.OpenTransactions())
				assert.Equal(t, eventlessBefore, eventlessOf(c))
				assert.Equal(t, lowBefore, c.LowWatermarkSCN(""))
				assert.Len(t, env.cache.allKeys(), keysBefore)
			})
		}
	}
}

// TestForgetEventlessTransactionRestartsAtNextRow checks that a row of a
// forgotten transaction starts it again at that row's SCN, and that it ends
// normally.
func TestForgetEventlessTransactionRestartsAtNextRow(t *testing.T) {
	for cacheName, newCache := range forgetCaches(t) {
		for _, end := range []string{"commit", "rollback"} {
			t.Run(cacheName+"/"+end, func(t *testing.T) {
				ctx := t.Context()
				c, env := newCache()
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.StartTransaction(ctx, "b", 150))
				require.NoError(t, c.AddEvent(ctx, "b", 151, testDML))
				forgotten, err := c.ForgetEventlessTransaction(ctx, "a")
				require.NoError(t, err)
				require.True(t, forgotten)
				require.Equal(t, int64(1), env.activeGauge())

				require.NoError(t, c.AddEvent(ctx, "a", 300, testDML))
				txn, err := c.GetTransaction(ctx, "a")
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Equal(t, uint64(300), txn.SCN, "it starts at the new row, not at the old START")
				assert.Len(t, txn.Events, 1)
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"a": 300, "b": 150}, c.OpenTransactions())
				assert.Empty(t, eventlessOf(c))
				assert.Equal(t, int64(2), env.activeGauge())
				assert.Equal(t, int64(2), env.eventsGauge())
				assert.False(t, c.IsDiscarded("a"))

				if end == "commit" {
					require.NoError(t, c.CommitTransaction(ctx, "a"))
				} else {
					require.NoError(t, c.RollbackTransaction(ctx, "a"))
				}
				assert.Equal(t, int64(1), env.activeGauge())
				assert.Equal(t, int64(1), env.eventsGauge())
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 150}, c.OpenTransactions())
				assert.False(t, c.IsDiscarded("a"))
				assert.Empty(t, env.keysOf("a"))
			})
		}
	}
}

// TestForgetEventlessTransactionOthersUntouched checks that forgetting one
// transaction leaves the others as they were.
func TestForgetEventlessTransactionOthersUntouched(t *testing.T) {
	for cacheName, newCache := range forgetCaches(t) {
		t.Run(cacheName, func(t *testing.T) {
			ctx := t.Context()
			c, env := newCache()
			require.NoError(t, c.StartTransaction(ctx, "a", 100))
			require.NoError(t, c.StartTransaction(ctx, "e", 120))
			require.NoError(t, c.StartTransaction(ctx, "b", 150))
			require.NoError(t, c.AddEvent(ctx, "b", 151, testDML))

			forgotten, err := c.ForgetEventlessTransaction(ctx, "a")
			require.NoError(t, err)
			require.True(t, forgotten)
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"e": 120}, eventlessOf(c))
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 150}, c.OpenTransactions())
			assert.Equal(t, int64(2), env.activeGauge())
			if cacheName == "connect cache resource" {
				assert.NotEmpty(t, env.keysOf("e"))
				assert.NotEmpty(t, env.keysOf("b"))
			}
		})
	}
}

// TestConnectCacheForgetDeleteFailure checks that a failed key delete returns
// an error and leaves the transaction, its keys and the gauges as they were, so
// the caller retries.
func TestConnectCacheForgetDeleteFailure(t *testing.T) {
	env := newFaultEnv(t)
	c := env.newCache(0)
	ctx := t.Context()
	require.NoError(t, c.StartTransaction(ctx, "a", 100))
	require.NoError(t, c.StartTransaction(ctx, "b", 200))
	before := env.snapshot(c)
	require.Equal(t, int64(2), env.activeGauge())

	env.cache.failDelete(c.toMetaKey("a"), 1)
	forgotten, err := c.ForgetEventlessTransaction(ctx, "a")
	require.ErrorContains(t, err, "deleting keys of forgotten transaction a")
	require.ErrorIs(t, err, errBoom)
	assert.False(t, forgotten)
	assert.Equal(t, before, env.snapshot(c), "nothing changed")
	assert.False(t, c.IsDiscarded("a"))
	assert.Contains(t, eventlessOf(c), sqlredo.TransactionID("a"), "still tracked, so the next cycle retries")
	assert.True(t, env.cache.has(c.toMetaKey("a")))

	forgotten, err = c.ForgetEventlessTransaction(ctx, "a")
	require.NoError(t, err)
	assert.True(t, forgotten)
	assert.Equal(t, int64(1), env.activeGauge())
	assert.Empty(t, env.keysOf("a"))
	assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 200}, eventlessOf(c))
}

// TestConnectCacheForgetSurvivesRestart checks that a new cache over the same
// stored state, as after a restart, has no trace of a forgotten transaction,
// while it adopts one that was not forgotten.
func TestConnectCacheForgetSurvivesRestart(t *testing.T) {
	env := newFaultEnv(t)
	ctx := t.Context()
	c := env.newCache(0)
	require.NoError(t, c.StartTransaction(ctx, "a", 100))
	require.NoError(t, c.StartTransaction(ctx, "kept", 110))
	forgotten, err := c.ForgetEventlessTransaction(ctx, "a")
	require.NoError(t, err)
	require.True(t, forgotten)

	restarted := env.newCache(0)
	// The reader mines the START of both again, as a checkpoint below them would.
	require.NoError(t, restarted.StartTransaction(ctx, "kept", 110))
	assert.Equal(t, map[sqlredo.TransactionID]uint64{"kept": 110}, eventlessOf(restarted), "the control is adopted")

	txn, err := restarted.GetTransaction(ctx, "a")
	require.NoError(t, err)
	assert.Nil(t, txn)
	assert.False(t, restarted.IsDiscarded("a"))
	assert.NotContains(t, restarted.OpenTransactions(), sqlredo.TransactionID("a"))
	assert.NotContains(t, eventlessOf(restarted), sqlredo.TransactionID("a"))
	assert.Equal(t, uint64(math.MaxUint64), restarted.LowWatermarkSCN(""), "it holds nothing")

	// A row of it starts it at the row.
	require.NoError(t, restarted.AddEvent(ctx, "a", 400, testDML))
	txn, err = restarted.GetTransaction(ctx, "a")
	require.NoError(t, err)
	require.NotNil(t, txn)
	assert.Equal(t, uint64(400), txn.SCN)
	assert.Equal(t, uint64(400), restarted.LowWatermarkSCN("kept"))
}
