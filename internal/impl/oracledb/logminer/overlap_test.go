// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// This file tests two running inputs that use the same transaction cache and
// key, as in a rolling restart where the new process starts before the old one
// stops. They may publish a row more than once, but must never lose one.

// sharedCacheErr is part of the error an input fails with when it finds that
// another one took over a transaction it has open.
const sharedCacheErr = "another running oracledb_cdc input"

// overlap is what the two inputs share: the redo, the transaction cache and the
// stored checkpoint.
type overlap struct {
	t         *testing.T
	opts      rigOpts
	rows      []scriptRow
	stored    uint64 // the checkpoint a restart resumes from
	published []any
}

func newOverlap(t *testing.T, lob bool, rows ...scriptRow) *overlap {
	res, _ := newFlakyCacheResources(t)
	return &overlap{
		t: t, rows: rows, stored: rigBase,
		opts: rigOpts{
			cacheName: "connect cache resource", strategy: WindowStrategySCNWindow, lob: lob,
			newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
		},
	}
}

// overlapInput is one of the two inputs.
type overlapInput struct {
	*overlap
	rig *cycleRig
}

func (o *overlap) start() *overlapInput {
	in := &overlapInput{overlap: o}
	in.connect()
	return in
}

// connect starts from the stored checkpoint with a new miner and a new cache
// instance, as the input does after an error.
func (in *overlapInput) connect() {
	in.rig = in.opts.newRig(in.t)
	in.rig.script(in.rows...)
	in.rig.lm.currentSCN = in.stored
}

// cycle runs one mining cycle, then stores the checkpoint or, after any error,
// restarts the input. The checkpoint must not pass the START of transaction T
// before row A of T is published.
func (in *overlapInput) cycle(tip uint64) {
	in.t.Helper()
	err := in.rig.cycle(tip)
	in.published = append(in.published, in.rig.ids()...)
	in.rig.pub.messages = nil
	if err != nil {
		in.connect()
		return
	}
	if in.stored = in.rig.checkpoint(); in.stored >= in.rows[0].scn {
		require.Contains(in.t, in.published, "A", "checkpoint %d is past an unpublished transaction", in.stored)
	}
}

func TestSharedCacheLosesNoRow(t *testing.T) {
	scripts := []struct {
		name string
		rows []scriptRow
	}{
		{
			name: "row buffered by both",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1050, xidT, "A"), rowCommit(1480, xidT)),
		},
		{
			name: "no events until both have it open",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1450, xidT, "A"), rowCommit(1480, xidT)),
		},
	}
	for _, script := range scripts {
		for _, oldLast := range []bool{false, true} {
			for _, oldCommitsFirst := range []bool{false, true} {
				for _, lob := range []bool{false, true} {
					name := fmt.Sprintf("%s/old touches the cache last=%t/old mines the COMMIT first=%t/lob=%t", script.name, oldLast, oldCommitsFirst, lob)
					t.Run(name, func(t *testing.T) {
						o := newOverlap(t, lob, script.rows...)
						oldIn := o.start()
						for _, tip := range []uint64{1100, 1200, 1300} {
							oldIn.cycle(tip)
						}
						newIn := o.start()
						for _, tip := range []uint64{1310, 1320, 1330} {
							newIn.cycle(tip)
						}
						if oldLast {
							oldIn.cycle(1340)
						}
						order := []*overlapInput{newIn, oldIn}
						if oldCommitsFirst {
							order = []*overlapInput{oldIn, newIn}
						}
						for _, tip := range []uint64{1500, 1600, 1700} {
							for _, in := range order {
								in.cycle(tip)
							}
						}
						assert.Contains(t, o.published, "A")
					})
				}
			}
		}
	}
}

// TestSharedCacheTakenBack checks every order of six more cycles once both
// inputs have the transaction open. An input that restarts takes the
// transaction back from the other one, which must then restart in its turn.
func TestSharedCacheTakenBack(t *testing.T) {
	const cycles = 6
	firstTip := uint64(1200)
	for commitCycle := range cycles {
		commitSCN := firstTip + uint64(commitCycle)*100 - 50
		for order := range 1 << cycles {
			t.Run(fmt.Sprintf("commit in cycle %d/order %0*b", commitCycle, cycles, order), func(t *testing.T) {
				o := newOverlap(t, false, rowStart(1010, xidT), rsRow(1050, xidT, "A"), rowCommit(commitSCN, xidT))
				inputs := []*overlapInput{o.start(), o.start()}
				inputs[0].cycle(1100)
				inputs[1].cycle(1110)
				for i := range cycles {
					inputs[order>>i&1].cycle(firstTip + uint64(i)*100)
				}
				// The first of these may end in a restart, the second then
				// reaches the COMMIT.
				inputs[0].cycle(2000)
				inputs[0].cycle(2100)
				assert.Contains(t, o.published, "A")
			})
		}
	}
}

// snapshot returns a copy of what the cache holds.
func (c *faultCache) snapshot() map[string][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.items)
}

// TestConnectCacheTakenOver checks that every operation on an open transaction
// fails once another input wrote its metadata, and changes neither the cache
// nor the state and gauges of the caller.
func TestConnectCacheTakenOver(t *testing.T) {
	const id = sqlredo.TransactionID("a")
	ops := []struct {
		name string
		// eventlessOnly is set if the operation reads no metadata for a
		// transaction that has events.
		eventlessOnly bool
		call          func(t *testing.T, c *ConnectCacheResource) error
	}{
		{name: "start", call: func(t *testing.T, c *ConnectCacheResource) error { return c.StartTransaction(t.Context(), id, 100) }},
		{name: "add", call: func(t *testing.T, c *ConnectCacheResource) error { return c.AddEvent(t.Context(), id, 102, testDML) }},
		{name: "get", call: func(t *testing.T, c *ConnectCacheResource) error {
			_, err := c.GetTransaction(t.Context(), id)
			return err
		}},
		{name: "commit", call: func(t *testing.T, c *ConnectCacheResource) error { return c.CommitTransaction(t.Context(), id) }},
		{name: "rollback", call: func(t *testing.T, c *ConnectCacheResource) error { return c.RollbackTransaction(t.Context(), id) }},
		{name: "discard", call: func(t *testing.T, c *ConnectCacheResource) error { return c.DiscardTransaction(t.Context(), id) }},
		{name: "include in low watermark", eventlessOnly: true, call: func(t *testing.T, c *ConnectCacheResource) error {
			return c.IncludeInLowWatermark(t.Context(), id)
		}},
	}
	for _, op := range ops {
		for _, events := range []int{0, 2} {
			if op.eventlessOnly && events > 0 {
				continue
			}
			t.Run(fmt.Sprintf("%s/events=%d", op.name, events), func(t *testing.T) {
				env := newFaultEnv(t)
				first := env.newCache(0)
				require.NoError(t, first.StartTransaction(t.Context(), id, 100))
				for range events {
					require.NoError(t, first.AddEvent(t.Context(), id, 101, testDML))
				}
				second := env.newCache(0)
				require.NoError(t, second.StartTransaction(t.Context(), id, 100))
				require.NoError(t, second.AddEvent(t.Context(), id, 101, testDML))
				state, items := env.snapshot(first), env.cache.snapshot()

				// A retry must fail in the same way.
				for range 2 {
					require.ErrorContains(t, op.call(t, first), sharedCacheErr)
					assert.Equal(t, state, env.snapshot(first))
					assert.Equal(t, items, env.cache.snapshot())
					assert.False(t, first.IsDiscarded(id))
				}
			})
		}
	}
}

// TestConnectCacheDiscardedLeavesOtherInput checks that an input that discarded
// a transaction does not delete what another input stores for it.
func TestConnectCacheDiscardedLeavesOtherInput(t *testing.T) {
	const id = sqlredo.TransactionID("a")
	for _, end := range []struct {
		name string
		call func(t *testing.T, c *ConnectCacheResource) error
	}{
		{"commit", func(t *testing.T, c *ConnectCacheResource) error { return c.CommitTransaction(t.Context(), id) }},
		{"rollback", func(t *testing.T, c *ConnectCacheResource) error { return c.RollbackTransaction(t.Context(), id) }},
	} {
		t.Run(end.name, func(t *testing.T) {
			env := newFaultEnv(t)
			first := env.newCache(0)
			require.NoError(t, first.StartTransaction(t.Context(), id, 100))
			require.NoError(t, first.DiscardTransaction(t.Context(), id))
			second := env.newCache(0)
			require.NoError(t, second.StartTransaction(t.Context(), id, 100))
			require.NoError(t, second.AddEvent(t.Context(), id, 101, testDML))
			state, items := env.snapshot(first), env.cache.snapshot()

			require.NoError(t, first.StartTransaction(t.Context(), id, 100))
			require.NoError(t, first.AddEvent(t.Context(), id, 101, testDML))
			require.NoError(t, first.IncludeInLowWatermark(t.Context(), id))
			require.NoError(t, first.DiscardTransaction(t.Context(), id))
			// The miner reads the transaction at COMMIT, also a discarded one.
			txn, err := first.GetTransaction(t.Context(), id)
			require.NoError(t, err)
			assert.Nil(t, txn)
			require.NoError(t, end.call(t, first))

			assert.False(t, first.IsDiscarded(id))
			assert.Equal(t, state, env.snapshot(first))
			assert.Equal(t, items, env.cache.snapshot())
		})
	}
}
