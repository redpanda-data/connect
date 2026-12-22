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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// These tests cover how the database clock behaves when the mining window is
// small enough to be deferred (min_scn_window_size). A cycle that would put an
// open transaction over max_transaction_age at its database time is mined
// instead of deferred, and a cycle that reads up to its own CURRENT_SCN moves
// the clock to its own database time.
//
// The gauge oracledb_cdc_transactions_oldest_age_seconds is set from
// oldestTransactionAge at the end of every cycle, so the tests read that.

// clockCycle is what one cycle did.
type clockCycle struct {
	mined    bool      // a contents query ran
	hi       uint64    // the upper bound of the query, if it ran
	warnings int       // discard warnings logged so far
	gauge    int64     // the gauge after the cycle, in seconds
	clock    time.Time // the clock after the cycle
}

// clockStep runs one cycle with the database at tip and database time dbNow
// (zero for unknown), and reports what it did. A cycle mines at most one
// window.
func (r *cycleRig) clockStep(tip uint64, dbNow time.Time) clockCycle {
	r.t.Helper()
	before := len(r.calls)
	r.fc.dbNow = dbNow
	r.mustCycle(tip)
	require.LessOrEqual(r.t, len(r.calls), before+1, "a cycle mines at most one window")
	res := clockCycle{
		mined:    len(r.calls) == before+1,
		warnings: len(r.logs.discardWarnings()),
		gauge:    int64(r.lm.oldestTransactionAge() / time.Second),
		clock:    r.lm.minedAt,
	}
	if res.mined {
		res.hi = r.calls[before].hi
	}
	return res
}

// newDeferredRig returns a rig that mined one window up to SCN 1100 at
// database time t0 and defers every window of fewer than 1000 SCNs from there.
// prep runs after that first cycle.
func newDeferredRig(t *testing.T, o rigOpts, maxAge time.Duration, prep func(*cycleRig), rows ...scriptRow) *cycleRig {
	t.Helper()
	r := o.newRig(t)
	r.lm.cfg.MaxTransactionAge = maxAge
	r.script(rows...)
	r.fc.dbNow = t0
	r.mustCycle(1100)
	require.Equal(t, uint64(1100), r.lm.currentSCN)
	if prep != nil {
		prep(r)
	}
	r.lm.cfg.MinSCNWindowSize = 1000
	return r
}

func minutes(n int) time.Duration { return time.Duration(n) * time.Minute }

// TestClockDeferralForcesWindowForExpiringTransaction is the case of a quiet
// database: the tip stays under min_scn_window_size ahead of the reader, so
// every cycle is deferred, while the database time runs on. The first cycle
// whose database time puts the open transaction over the limit is mined, which
// moves the clock there, and the next cycle discards it. After that the cycles
// are deferred again.
func TestClockDeferralForcesWindowForExpiringTransaction(t *testing.T) {
	withRow := []scriptRow{rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0)}
	rowless := []scriptRow{rowStart(1010, xidT).at(0)}
	tests := []struct {
		name   string
		maxAge time.Duration
		rows   []scriptRow
	}{
		{name: "transaction with a row", maxAge: minutes(5), rows: withRow},
		{name: "row-less transaction holding the checkpoint", maxAge: minutes(5), rows: rowless},
		{name: "far under the limit at first", maxAge: minutes(60), rows: withRow},
	}
	const cycles = 600 // ten hours of database time
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := newDeferredRig(t, o, test.maxAge, nil, test.rows...)
				require.Equal(t, uint64(1009), r.checkpoint(), "the transaction holds the checkpoint")

				// The first cycle whose database time is over the limit.
				firstOver := int(test.maxAge/time.Minute) + 1
				var minedCycles, discardCycles []int
				prevWarnings := 0
				for k := 1; k <= cycles; k++ {
					tip := 1100 + uint64(k)
					res := r.clockStep(tip, t0.Add(minutes(k)))
					if res.mined {
						minedCycles = append(minedCycles, k)
					}
					if res.warnings > prevWarnings {
						discardCycles = append(discardCycles, k)
					}
					prevWarnings = res.warnings

					switch {
					case k < firstOver:
						assert.False(t, res.mined, "cycle %d is deferred", k)
						assert.True(t, res.clock.Equal(t0), "cycle %d: the clock is %s after t0", k, res.clock.Sub(t0))
						assert.Zero(t, res.gauge, "cycle %d: the gauge lags", k)
						assert.Equal(t, uint64(1009), r.checkpoint(), "cycle %d", k)
					case k == firstOver:
						assert.True(t, res.mined, "cycle %d would put it over the limit, so it is mined", k)
						assert.Equal(t, tip, res.hi, "cycle %d reads up to its own CURRENT_SCN", k)
						assert.True(t, res.clock.Equal(t0.Add(minutes(k))), "cycle %d: the clock is %s after t0", k, res.clock.Sub(t0))
						assert.Equal(t, int64(k*60), res.gauge, "cycle %d: the gauge sees the new clock", k)
						assert.Zero(t, res.warnings, "cycle %d: the discard is the next cycle's", k)
						assert.Equal(t, uint64(1009), r.checkpoint(), "cycle %d", k)
					case k == firstOver+1:
						assert.False(t, res.mined, "cycle %d is deferred", k)
						assert.Equal(t, 1, res.warnings, "cycle %d discards it", k)
						assert.Zero(t, res.gauge, "cycle %d", k)
						assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "cycle %d: it no longer holds the checkpoint", k)
					default:
						assert.False(t, res.mined, "cycle %d is deferred again", k)
						assert.Equal(t, 1, res.warnings, "cycle %d: discarded once", k)
						assert.Zero(t, res.gauge, "cycle %d", k)
					}
				}
				// One forced window beyond the first one, and nothing after.
				assert.Equal(t, []int{firstOver}, minedCycles)
				assert.Len(t, r.calls, 2)
				// The lateness of the discard behind the first cycle that was
				// over the limit by database time, in cycles.
				require.Equal(t, []int{firstOver + 1}, discardCycles)
				assert.Equal(t, 1, discardCycles[0]-firstOver, "lateness in cycles")
				if warnings := r.logs.discardWarnings(); assert.NotEmpty(t, warnings) {
					assert.Contains(t, warnings[0], xidT)
				}
				assert.Empty(t, r.pub.messages)
				assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
				assert.NotContains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))
			})
		}
	}
}

// TestClockDeferralWithoutLimit pins what happens with max_transaction_age 0:
// nothing is forced, deferred cycles stay deferred however far the database
// time runs ahead, and the gauge lags until a window is mined.
func TestClockDeferralWithoutLimit(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := newDeferredRig(t, o, 0, nil, rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0))
			for k := 1; k <= 600; k++ {
				res := r.clockStep(1100+uint64(k), t0.Add(minutes(k)))
				require.False(t, res.mined, "cycle %d stays deferred", k)
				require.True(t, res.clock.Equal(t0), "cycle %d", k)
				require.Zero(t, res.gauge, "cycle %d: the gauge reads 0 while the database is %d minutes on", k, k)
				require.Zero(t, res.warnings)
			}
			assert.Len(t, r.calls, 1)

			// A window that is mined moves the clock, and the gauge catches up.
			r.lm.cfg.MinSCNWindowSize = 1
			res := r.clockStep(1701, t0.Add(minutes(601)))
			assert.True(t, res.mined)
			assert.Equal(t, int64(601*60), res.gauge)
			assert.Zero(t, res.warnings, "no limit, no discard")
		})
	}
}

// TestClockDeferralNoOpenTransactions checks that nothing is forced when no
// transaction is open, however far the database time runs ahead.
func TestClockDeferralNoOpenTransactions(t *testing.T) {
	rows := []scriptRow{rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0), rowCommit(1030, xidT).at(0)}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := newDeferredRig(t, o, minutes(5), nil, rows...)
			require.Equal(t, []any{"1"}, r.ids())
			require.Empty(t, r.lm.openTxns)
			for k := 1; k <= 600; k++ {
				res := r.clockStep(1100+uint64(k), t0.Add(minutes(k)))
				require.False(t, res.mined, "cycle %d", k)
				require.Zero(t, res.warnings)
				require.Zero(t, res.gauge)
			}
			assert.Len(t, r.calls, 1)
			assert.Equal(t, []any{"1"}, r.ids())
		})
	}
}

// TestClockDeferralTwoTransactions has an older transaction that is over the
// limit when it is discarded and a younger one that crosses it later. Each is
// discarded once, at its own cycle.
func TestClockDeferralTwoTransactions(t *testing.T) {
	rows := []scriptRow{
		rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
		rowStart(1030, xidU).at(minutes(2)), rowInsert(1040, xidU, "2").at(minutes(2)),
	}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = minutes(5)
			r.script(rows...)
			r.fc.dbNow = t0.Add(minutes(2))
			r.mustCycle(1100)
			r.lm.cfg.MinSCNWindowSize = 1000
			require.True(t, r.lm.minedAt.Equal(t0.Add(minutes(2))))

			// Database time is 2m + k minutes. T is 2m+k old at that time and
			// U is k old, so T crosses 5m at k=4 and U (when the clock has
			// moved to 6m) at k=6.
			wantMined := map[int]bool{4: true, 6: true}
			wantDiscard := map[int]sqlredo.TransactionID{5: xidT, 7: xidU}
			seen := 0
			for k := 1; k <= 60; k++ {
				res := r.clockStep(1100+uint64(k), t0.Add(minutes(2+k)))
				assert.Equal(t, wantMined[k], res.mined, "cycle %d mined", k)
				if id, ok := wantDiscard[k]; ok {
					seen++
					assert.Equal(t, seen, res.warnings, "cycle %d discards %s", k, id)
					if warnings := r.logs.discardWarnings(); assert.GreaterOrEqual(t, len(warnings), seen) {
						assert.Contains(t, warnings[seen-1], "Transaction "+id)
					}
				} else if k <= 7 {
					assert.Equal(t, seen, res.warnings, "cycle %d", k)
				}
			}
			assert.Len(t, r.logs.discardWarnings(), 2, "each once")
			assert.Zero(t, r.lm.oldestTransactionAge())
			assert.Equal(t, r.lm.currentSCN, r.checkpoint())
			assert.Len(t, r.calls, 3, "the first window and two forced ones")
		})
	}
}

// TestClockDeferralCappedByWrittenRedo checks a tip held below CURRENT_SCN by
// the redo written so far. A window forced under the cap cannot move the clock
// to the database time, nothing is discarded while a COMMIT may sit in redo
// that is not written or read, and once the cap lifts the clock moves and the
// discard follows.
func TestClockDeferralCappedByWrittenRedo(t *testing.T) {
	open := []scriptRow{rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0)}
	for _, withCommit := range []bool{false, true} {
		for _, o := range rigVariants() {
			name := "quiet"
			rows := open
			if withCommit {
				name = "COMMIT in the unwritten redo"
				// Made before the database time of +1h, above the cap.
				rows = append(append([]scriptRow{}, open...), rowCommit(1180, xidT).at(minutes(1)))
			}
			t.Run(name+"/"+o.name(), func(t *testing.T) {
				r := newDeferredRig(t, o, minutes(5), nil, rows...)
				dbNow := t0.Add(time.Hour)

				// Redo is written up to 1160, CURRENT_SCN is 1200.
				r.fc.writtenRedoSCN = 1161
				res := r.clockStep(1200, dbNow)
				assert.True(t, res.mined, "it would cross the limit, so the window up to the cap is mined")
				assert.Equal(t, uint64(1160), res.hi)
				assert.True(t, res.clock.Equal(t0), "the clock is %s after t0", res.clock.Sub(t0))
				assert.Zero(t, res.warnings)
				assert.NotNil(t, r.lm.clockSample, "the sample waits for the reader to reach 1200")
				for range 3 {
					res = r.clockStep(1200, dbNow)
					assert.False(t, res.mined, "nothing is left to mine below the cap")
					assert.True(t, res.clock.Equal(t0))
					assert.Zero(t, res.warnings)
					assert.False(t, r.lm.txnCache.IsDiscarded(xidT))
				}

				// The log writer catches up, so the cap lifts.
				r.fc.writtenRedoSCN = 1201
				res = r.clockStep(1200, dbNow)
				assert.True(t, res.mined, "the window up to CURRENT_SCN is mined, once")
				assert.Equal(t, uint64(1200), res.hi)
				assert.True(t, res.clock.Equal(dbNow))
				assert.Nil(t, r.lm.clockSample)
				assert.Zero(t, res.warnings, "the discard is the next cycle's")
				res = r.clockStep(1200, dbNow)
				assert.False(t, res.mined)
				if withCommit {
					assert.Zero(t, res.warnings)
					assert.Equal(t, []any{"1"}, r.ids(), "delivered once")
					assertClean(t, r)
					return
				}
				assert.Equal(t, 1, res.warnings)
				assert.Empty(t, r.pub.messages)
				assert.Equal(t, r.lm.currentSCN, r.checkpoint())
				assert.Len(t, r.calls, 3, "one window under the cap and one after it")
			})
		}
	}
}

// TestClockDeferralWindowCap checks that a forced window that stops short of
// CURRENT_SCN, because of the scn_window or redo_volume cap, does not move the
// clock to the database time.
func TestClockDeferralWindowCap(t *testing.T) {
	open := []scriptRow{rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0)}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			prep := func(r *cycleRig) {
				if o.strategy == WindowStrategySCNWindow {
					r.lm.cfg.SCNWindowSize = 5
					return
				}
				// Two log files; the budget of one reaches only 1103.
				r.fc.filterLogRange = true
				r.fc.logFiles = []*LogFile{
					{FileName: "a.log", FirstSCN: 1, NextSCN: 1103, Sequence: 1, Type: "ARCHIVED", Thread: 1, Status: logStatusArchived, SizeBytes: 100},
					{FileName: "b.log", FirstSCN: 1103, NextSCN: 1 << 40, Sequence: 2, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100},
				}
			}
			r := newDeferredRig(t, o, minutes(5), prep, open...)

			var capped, discarded bool
			for k := 1; k <= 40 && !discarded; k++ {
				tip := 1100 + uint64(k)
				dbNow := t0.Add(minutes(k))
				res := r.clockStep(tip, dbNow)
				if res.mined && res.hi < tip {
					capped = true
					assert.True(t, res.clock.Before(dbNow), "cycle %d: window up to %d of %d, but the clock is %s after t0, at the database time", k, res.hi, tip, res.clock.Sub(t0))
				}
				if k < 6 {
					assert.False(t, res.mined, "cycle %d", k)
				}
				if res.warnings > 0 {
					discarded = true
					assert.True(t, res.clock.After(t0.Add(minutes(5))), "the clock is over the limit, at %s", res.clock.Sub(t0))
				}
			}
			assert.True(t, capped, "a forced window was capped")
			assert.True(t, discarded, "it is discarded once the clock gets there")
			assert.Len(t, r.logs.discardWarnings(), 1)
		})
	}
}

// TestClockDeferralUnknownDatabaseTime checks that nothing is forced or broken
// when the database time is unknown, and that forcing starts once it is known.
func TestClockDeferralUnknownDatabaseTime(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := newDeferredRig(t, o, minutes(5), nil, rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0))
			for k := 1; k <= 100; k++ {
				res := r.clockStep(1100+uint64(k), time.Time{})
				require.False(t, res.mined, "cycle %d", k)
				require.Zero(t, res.warnings)
				require.True(t, res.clock.Equal(t0))
				require.Nil(t, r.lm.clockSample)
			}
			// Known again, and over the limit.
			res := r.clockStep(1201, t0.Add(minutes(30)))
			assert.True(t, res.mined)
			assert.True(t, res.clock.Equal(t0.Add(minutes(30))))
			res = r.clockStep(1202, t0.Add(minutes(31)))
			assert.Equal(t, 1, res.warnings)
		})
	}
}

// TestClockMovesWhenCycleReadsToItsCurrentSCN checks the end of a cycle that
// reads up to its own CURRENT_SCN, outside the deferral: the clock takes the
// cycle's database time even when an older sample is pending, and a cycle that
// stops short does not.
func TestClockMovesWhenCycleReadsToItsCurrentSCN(t *testing.T) {
	r := rigVariants()[0].newRig(t) // scn_window, no deferral
	r.lm.cfg.SCNWindowSize = 50

	// Caught up with no sample pending.
	res := r.clockStep(1050, t0.Add(time.Hour))
	assert.True(t, res.mined)
	assert.True(t, res.clock.Equal(t0.Add(time.Hour)))
	assert.Nil(t, r.lm.clockSample)

	// Behind: the window stops at 1100 of 1200. The clock stays and the
	// sample taken now waits for the reader to reach 1200.
	res = r.clockStep(1200, t0.Add(2*time.Hour))
	assert.Equal(t, uint64(1100), res.hi)
	assert.True(t, res.clock.Equal(t0.Add(time.Hour)), "the clock is %s after t0", res.clock.Sub(t0))
	require.NotNil(t, r.lm.clockSample)
	assert.True(t, r.lm.clockSample.dbNow.Equal(t0.Add(2*time.Hour)))
	assert.Equal(t, uint64(1200), r.lm.clockSample.scn)

	// Behind again, the older sample stays.
	res = r.clockStep(1300, t0.Add(3*time.Hour))
	assert.Equal(t, uint64(1150), res.hi)
	assert.True(t, res.clock.Equal(t0.Add(time.Hour)))
	assert.True(t, r.lm.clockSample.dbNow.Equal(t0.Add(2*time.Hour)))

	// Reaches its CURRENT_SCN: the sample from +2h is reached too, and the
	// clock takes the cycle's own +4h, not the older sample's time.
	res = r.clockStep(1200, t0.Add(4*time.Hour))
	assert.Equal(t, uint64(1200), res.hi)
	assert.True(t, res.clock.Equal(t0.Add(4*time.Hour)), "the clock is %s after t0", res.clock.Sub(t0))
	assert.Nil(t, r.lm.clockSample, "the superseded sample is gone")
}

// TestClockDeferralNeverDiscardsDeliverableTransaction is the safety property:
// a transaction whose COMMIT is at or below the CURRENT_SCN of the cycle whose
// database time put it over age is delivered, and never discarded. The
// timestamps are physically consistent: SCN s was current at the database
// time t0 + (s-1100) * stepTime / stepSCN, so a COMMIT above a cycle's
// CURRENT_SCN was made after the cycle's database time.
func TestClockDeferralNeverDiscardsDeliverableTransaction(t *testing.T) {
	const maxAge = 5 * time.Minute
	for _, o := range rigVariants() {
		for _, stepSCN := range []uint64{1, 7, 60} {
			for _, stepTime := range []time.Duration{time.Minute, 3 * time.Minute, 7 * time.Minute} {
				// The first cycle whose database time is over the limit, and
				// its CURRENT_SCN.
				firstOver := uint64(maxAge/stepTime) + 1
				overSCN := 1100 + firstOver*stepSCN
				commits := map[int64]bool{-50: true, 1: true}
				for _, d := range []int64{-1, 0, 1} {
					commits[int64(overSCN)-1100+d] = true
				}
				commits[int64(overSCN)-1100+int64(stepSCN)] = true
				commits[int64(overSCN)-1100+3*int64(stepSCN)] = true
				for off := range commits {
					if off == 0 {
						continue
					}
					commitSCN := uint64(1100 + off)
					t.Run(fmt.Sprintf("%s/step %d SCN per %s/COMMIT at %d", o.name(), stepSCN, stepTime, commitSCN), func(t *testing.T) {
						stamp := time.Duration(max(off, 0)) * stepTime / time.Duration(stepSCN)
						r := newDeferredRig(t, o, maxAge, nil,
							rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
							rowCommit(commitSCN, xidT).at(stamp))
						deliverable := commitSCN <= overSCN
						if off < 0 {
							require.Equal(t, []any{"1"}, r.ids(), "committed in the first window")
						}

						cycles := firstOver + 25
						for k := uint64(1); k <= cycles; k++ {
							r.clockStep(1100+k*stepSCN, t0.Add(time.Duration(k)*stepTime))
							if deliverable {
								require.Empty(t, r.logs.discardWarnings(), "cycle %d: COMMIT %d is at or below CURRENT_SCN %d", k, commitSCN, overSCN)
							}
						}
						// Everything left is read.
						r.lm.cfg.MinSCNWindowSize = 1
						r.clockStep(1100+(cycles+1)*stepSCN+uint64(max(off, 0)), t0.Add(time.Duration(cycles+1)*stepTime))
						if deliverable {
							assert.Empty(t, r.logs.discardWarnings())
							assert.Equal(t, []any{"1"}, r.ids(), "delivered once")
						} else {
							assert.Len(t, r.logs.discardWarnings(), 1, "open past the limit at the database time, discarded once")
							assert.Empty(t, r.pub.messages)
						}
						assertClean(t, r)
					})
				}
			}
		}
	}
}

// TestClockDeferralAfterRestart checks a durable cache holding a transaction
// that this process has not mined the START of: its age is unknown, so nothing
// is forced and nothing is discarded until the START is mined again.
func TestClockDeferralAfterRestart(t *testing.T) {
	for _, withRow := range []bool{false, true} {
		name := "row-less"
		rows := []scriptRow{rowStart(1010, xidT).at(0)}
		if withRow {
			name = "with a row"
			rows = append(rows, rowInsert(1020, xidT, "1").at(0))
		}
		t.Run(name, func(t *testing.T) {
			res, _ := newFlakyCacheResources(t)
			o := rigOpts{
				cacheName: "connect cache resource", strategy: WindowStrategySCNWindow,
				newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
			}
			before := o.newRig(t)
			before.script(rows...)
			before.mustCycle(1100)
			require.Equal(t, uint64(1009), before.checkpoint())

			r := o.newRig(t)
			r.script(rows...)
			r.lm.cfg.MaxTransactionAge = minutes(5)
			r.lm.cfg.MinSCNWindowSize = 1000
			r.lm.currentSCN = 1009 // resumes from the checkpoint
			_, known := r.lm.transactionAge(xidT)
			require.False(t, known)

			for k := 1; k <= 50; k++ {
				c := r.clockStep(1100+uint64(k), t0.Add(time.Duration(k)*time.Hour))
				require.False(t, c.mined, "cycle %d", k)
				require.Zero(t, c.warnings, "cycle %d", k)
				require.Zero(t, c.gauge, "cycle %d", k)
				require.True(t, c.clock.IsZero(), "cycle %d", k)
			}
			assert.Empty(t, r.calls)
			assert.False(t, r.lm.txnCache.IsDiscarded(xidT))

			// The START is mined again, which makes its age known.
			r.lm.cfg.MinSCNWindowSize = 1
			c := r.clockStep(1200, t0.Add(60*time.Hour))
			assert.True(t, c.mined)
			assert.Zero(t, c.warnings, "it is aged by the next cycle")
			_, known = r.lm.transactionAge(xidT)
			assert.True(t, known)
			c = r.clockStep(1201, t0.Add(60*time.Hour))
			assert.Equal(t, 1, c.warnings)
		})
	}
}

// TestClockDeferralUnknownTransactionAge checks that an open transaction whose
// age is unknown does not force a window, as the discard cannot act on it
// either, even when the clock is known and other state is tracked.
func TestClockDeferralUnknownTransactionAge(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := newDeferredRig(t, o, minutes(5), nil, rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0))
			st := r.lm.openTxns[xidT]
			require.NotNil(t, st)
			st.startedAt = time.Time{}
			_, known := r.lm.transactionAge(xidT)
			require.False(t, known)

			for k := 1; k <= 100; k++ {
				res := r.clockStep(1100+uint64(k), t0.Add(minutes(k)))
				require.False(t, res.mined, "cycle %d", k)
				require.Zero(t, res.warnings, "cycle %d", k)
			}
		})
	}
}
