// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// Tests of the merge of re-mined rows into the rows a transaction already
// buffered (see prepareReplayedTxn): the first replay of a transaction resets
// it and builds a row index, later windows keep the buffer and add only the
// rows it lacks.

// countingCache counts the calls that write to the cache it wraps.
type countingCache struct {
	TransactionCache
	adds      int
	rollbacks int
}

func (c *countingCache) wrap(inner TransactionCache) TransactionCache {
	c.TransactionCache = inner
	return c
}

func (c *countingCache) AddEvent(ctx context.Context, id sqlredo.TransactionID, scn uint64, ev *sqlredo.DMLEvent) error {
	c.adds++
	return c.TransactionCache.AddEvent(ctx, id, scn, ev)
}

func (c *countingCache) RollbackTransaction(ctx context.Context, id sqlredo.TransactionID) error {
	c.rollbacks++
	return c.TransactionCache.RollbackTransaction(ctx, id)
}

// allVariants runs under both caches, with LOB handling on and off.
func allVariants() []rigOpts { return append(rigVariants(false), rigVariants(true)...) }

// rsRow is an INSERT with an RS_ID of its own, padded as Oracle pads it.
func rsRow(scn uint64, xid, id string) scriptRow {
	return rowInsert(scn, xid, id).withRS(fmt.Sprintf(" 0x000027.%08x.0010 ", scn), 0)
}

// groupRow is a DELETE that shares rs and ssn with the other rows of its record.
func groupRow(scn uint64, xid, id, rs string, ssn int64) scriptRow {
	return scriptRow{
		scn: scn, op: 2, xid: xid, ts: defaultRowTime(scn),
		sql: fmt.Sprintf(`delete from "S"."T" where "ID" = '%s';`, id),
	}.withRS(rs, ssn)
}

// tipsN is n windows of 100 SCNs from rigBase.
func tipsN(n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = rigBase + uint64(i+1)*100
	}
	return out
}

func rowsOf(rows ...scriptRow) []scriptRow { return rows }

func rowSeqs(r *cycleRig) []int {
	out := make([]int, len(r.pub.messages))
	for i, m := range r.pub.messages {
		out[i] = m.RowSeq
	}
	return out
}

// keepScenario is a script of windows through which a transaction is merged.
type keepScenario struct {
	name      string
	lobOnly   bool
	maxEvents int
	rows      []scriptRow
	tips      []uint64
	// faults by contents query number; a plain failure is retried at once.
	faults map[int]queryFault
	want   []any
	// noIdeal skips the comparison with a single window run.
	noIdeal bool
	check   func(t *testing.T, r *cycleRig, cc *countingCache)
}

func runKeepScenarios(t *testing.T, scenarios []keepScenario) {
	t.Helper()
	for _, sc := range scenarios {
		for _, o := range allVariants() {
			if sc.lobOnly && !o.lob {
				continue
			}
			t.Run(sc.name+"/"+o.name(), func(t *testing.T) {
				cc := &countingCache{}
				o.wrap, o.maxEvents = cc.wrap, sc.maxEvents
				r := o.newRig(t)
				r.script(sc.rows...)
				r.faults = sc.faults
				for _, tip := range sc.tips {
					for attempt := 0; ; attempt++ {
						err := r.cycle(tip)
						if err == nil {
							break
						}
						require.ErrorIs(t, err, errBoom)
						require.Less(t, attempt, len(sc.faults), "the retries keep failing")
					}
				}
				assert.Equal(t, sc.want, r.ids())
				if !sc.noIdeal {
					ideal := o
					ideal.wrap = nil
					assert.Equal(t, ideal.ideal(t, sc.tips[len(sc.tips)-1], sc.rows...), deliveredOf(r.pub), "the same rows as without a replay")
				}
				if sc.check != nil {
					sc.check(t, r, cc)
				}
				assertClean(t, r)
			})
		}
	}
}

// lateMiddleRows is the transaction most scenarios start from: B is withheld
// until the third contents query, which is the first window that merges.
func lateMiddleRows() []scriptRow {
	return rowsOf(
		rowStart(1010, xidT),
		rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rsRow(1040, xidT, "C"),
		rsRow(1250, xidT, "D"),
		rowCommit(1350, xidT),
	)
}

// TestKeepSkipsBufferedRows checks that once a transaction has been replayed
// once, later windows read its rows again but write none of them to the cache,
// and that it is published once, in redo order, at its COMMIT.
func TestKeepSkipsBufferedRows(t *testing.T) {
	const n = 6
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			cc := &countingCache{}
			o.wrap = cc.wrap
			r := o.newRig(t)
			var want []any
			rows := []scriptRow{rowStart(1010, xidT)}
			for i := range n {
				id := fmt.Sprintf("r%d", i)
				want = append(want, id)
				rows = append(rows, rsRow(1020+uint64(i)*10, xidT, id))
			}
			rows = append(rows, rowCommit(1900, xidT))
			r.script(rows...)

			r.mustCycle(1100)
			assert.Equal(t, n, cc.adds, "mined once")
			assert.Zero(t, cc.rollbacks)

			r.mustCycle(1200)
			assert.Equal(t, 2*n, cc.adds, "the first replay resets and rebuilds")
			assert.Equal(t, 1, cc.rollbacks)

			for i := range 5 {
				r.mustCycle(1300 + uint64(i)*100)
				q := r.calls[len(r.calls)-1]
				assert.True(t, q.filtered)
				assert.Len(t, q.servedSCNs(), n+1, "every row is read again: the START and %d rows", n)
				assert.Equal(t, 2*n, cc.adds, "window %d adds nothing", i)
				assert.Equal(t, 1, cc.rollbacks, "window %d does not reset", i)
				txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Len(t, txn.Events, n)
			}
			assert.Empty(t, r.pub.messages)

			r.mustCycle(1900)
			assert.Equal(t, want, r.ids())
			assert.Equal(t, []int{0, 0, 0, 0, 0, 0}, rowSeqs(r))
			ideal := o
			ideal.wrap = nil
			assert.Equal(t, ideal.ideal(t, 1900, rows...), deliveredOf(r.pub))
			assertClean(t, r)
		})
	}
}

// TestKeepLateRows covers rows LogMiner returns late, in every position.
func TestKeepLateRows(t *testing.T) {
	scenarios := []keepScenario{
		{
			name: "late row in the middle, new row after it",
			rows: lateMiddleRows(),
			tips: tipsN(4),
			want: []any{"A", "B", "C", "D"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 2+2+2, cc.adds, "mined and rebuilt without B, then only B and D are added")
			},
		},
		{
			name: "late row is the first row",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A").withheldUntil(3), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"),
				rsRow(1250, xidT, "D"), rowCommit(1350, xidT),
			),
			tips: tipsN(4),
			want: []any{"A", "B", "C", "D"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 2+2+2, cc.adds)
			},
		},
		{
			name: "two late rows in one window",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rsRow(1040, xidT, "C"),
				rsRow(1050, xidT, "D").withheldUntil(3), rsRow(1060, xidT, "E"), rowCommit(1350, xidT),
			),
			tips: tipsN(4),
			want: []any{"A", "B", "C", "D", "E"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 3+3+2, cc.adds)
			},
		},
		{
			name: "late rows at both ends",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A").withheldUntil(3), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"),
				rsRow(1050, xidT, "D").withheldUntil(3), rowCommit(1350, xidT),
			),
			tips: tipsN(4),
			want: []any{"A", "B", "C", "D"},
		},
		{
			name: "late row revealed after several keep windows",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(6), rsRow(1040, xidT, "C"),
				rowCommit(1790, xidT),
			),
			tips: tipsN(8),
			want: []any{"A", "B", "C"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 2+2+1, cc.adds, "only B is added after the first replay")
				assert.Equal(t, 1, cc.rollbacks)
			},
		},
		{
			name: "late rows revealed in different windows, each in its position",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rsRow(1040, xidT, "C"),
				rsRow(1050, xidT, "D").withheldUntil(5), rsRow(1060, xidT, "E"),
				rsRow(1070, xidT, "F").withheldUntil(7), rowCommit(1790, xidT),
			),
			tips: tipsN(8),
			want: []any{"A", "B", "C", "D", "E", "F"},
		},
		{
			name: "the transaction gets its rows only after it was replayed twice",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A").withheldUntil(5), rsRow(1030, xidT, "B").withheldUntil(5),
				rowCommit(1790, xidT),
			),
			tips: tipsN(8),
			want: []any{"A", "B"},
		},
	}
	runKeepScenarios(t, scenarios)
}

// TestKeepRowsNotReturned checks that a buffered row a later re-read does not
// return stays buffered and is published once, in its place.
func TestKeepRowsNotReturned(t *testing.T) {
	runKeepScenarios(t, []keepScenario{
		{
			name: "row in the middle",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").vanishingFrom(3), rsRow(1040, xidT, "C"),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
			check: func(t *testing.T, r *cycleRig, _ *countingCache) {
				assert.NotEmpty(t, r.logs.lines(slog.LevelDebug, "did not return"))
			},
		},
		{
			name: "first row",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A").vanishingFrom(3), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "last row",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C").vanishingFrom(3),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "every row not returned",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A").vanishingFrom(3), rsRow(1030, xidT, "B").vanishingFrom(3),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B"},
		},
	})
}

// TestKeepLateRowBeforeRowNotReturned combines the two: B is buffered, a later
// window does not return it, and C, which comes after B in redo, is revealed
// only then. C is inserted at the cursor, which still stands before B, so it
// is published before B.
func TestKeepLateRowBeforeRowNotReturned(t *testing.T) {
	runKeepScenarios(t, []keepScenario{
		{
			name: "C is revealed while B is not returned",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").vanishingFrom(3),
				rsRow(1040, xidT, "C").withheldUntil(4), rsRow(1050, xidT, "D"),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C", "D"},
		},
	})
}

// TestKeepBulkRecords covers rows that share one (RS_ID, SSN), such as the rows
// of a bulk DELETE.
func TestKeepBulkRecords(t *testing.T) {
	const rs = " 0x000027.000000aa.0010 "
	group := func(late int, n int) []scriptRow {
		var rows []scriptRow
		for i := range n {
			row := groupRow(1020+uint64(i)*10, xidT, fmt.Sprintf("d%d", i+1), rs, 7)
			if i+1 == late {
				row = row.withheldUntil(3)
			}
			rows = append(rows, row)
		}
		return rows
	}
	build := func(late, n int) []scriptRow {
		rows := rowsOf(rowStart(1010, xidT))
		rows = append(rows, group(late, n)...)
		return append(rows, rsRow(1100, xidT, "E"), rowCommit(1450, xidT))
	}
	checkSeq := func(want ...int) func(*testing.T, *cycleRig, *countingCache) {
		return func(t *testing.T, r *cycleRig, _ *countingCache) { assert.Equal(t, want, rowSeqs(r)) }
	}
	runKeepScenarios(t, []keepScenario{
		{
			name: "re-reading the group does not duplicate it",
			rows: build(0, 4),
			tips: tipsN(5),
			want: []any{"d1", "d2", "d3", "d4", "E"},
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				assert.Equal(t, 5+5, cc.adds)
				checkSeq(0, 1, 2, 3, 0)(t, r, cc)
			},
		},
		{
			name: "a group that gains its last row on a re-read gets exactly that row",
			rows: build(4, 4),
			tips: tipsN(5),
			want: []any{"d1", "d2", "d3", "d4", "E"},
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				assert.Equal(t, 4+4+1, cc.adds)
				checkSeq(0, 1, 2, 3, 0)(t, r, cc)
			},
		},
		{
			name: "two groups with the same SSN and another RS_ID",
			rows: rowsOf(
				rowStart(1010, xidT),
				groupRow(1020, xidT, "a1", rs, 7), groupRow(1030, xidT, "a2", rs, 7),
				groupRow(1040, xidT, "b1", " 0x000027.000000bb.0010 ", 7), groupRow(1050, xidT, "b2", " 0x000027.000000bb.0010 ", 7),
				groupRow(1060, xidT, "c1", rs, 8), rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"a1", "a2", "b1", "b2", "c1"},
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				assert.Equal(t, []int{0, 1, 0, 1, 0}, rowSeqs(r))
				assert.Equal(t, 5+5, cc.adds)
			},
		},
	})
}

// TestKeepBulkRecordMemberRevealedLate is a bulk record whose middle (or first)
// row is returned late. The rows of a record are told apart only by their
// order, so a late member that is not the last one takes the place of a row that
// is already buffered, and the last row is added a second time.
func TestKeepBulkRecordMemberRevealedLate(t *testing.T) {
	const rs = " 0x000027.000000aa.0010 "
	for name, late := range map[string]string{"middle": "d2", "first": "d1"} {
		rows := rowsOf(rowStart(1010, xidT))
		for i := range 3 {
			id := fmt.Sprintf("d%d", i+1)
			row := groupRow(1020+uint64(i)*10, xidT, id, rs, 7)
			if id == late {
				row = row.withheldUntil(3)
			}
			rows = append(rows, row)
		}
		rows = append(rows, rsRow(1100, xidT, "E"), rowCommit(1450, xidT))
		runKeepScenarios(t, []keepScenario{{
			name: name + " member is late",
			rows: rows,
			tips: tipsN(5),
			want: []any{"d1", "d2", "d3", "E"},
		}})
	}
}

// TestKeepRowWithoutRSID checks that a transaction with a row that has no
// RS_ID is reset in every window, and published correctly.
func TestKeepRowWithoutRSID(t *testing.T) {
	blank := func(r scriptRow) scriptRow { return r.withRS("   ", 0) }
	runKeepScenarios(t, []keepScenario{
		{
			name: "NULL RS_ID from the start",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rowInsert(1030, xidT, "B"), rsRow(1040, xidT, "C"),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 5-1, cc.rollbacks, "reset in every replay window")
				assert.Equal(t, 3*5, cc.adds, "rebuilt in every window")
			},
		},
		{
			name: "blank RS_ID",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), blank(rowInsert(1030, xidT, "B")), rsRow(1040, xidT, "C"),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 5-1, cc.rollbacks)
			},
		},
		{
			name: "the row without RS_ID is the only row",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A"},
		},
		{
			name: "the row without RS_ID arrives late, in keep mode, and the COMMIT follows at once",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rowInsert(1030, xidT, "B").withheldUntil(4), rsRow(1040, xidT, "C"),
				rowCommit(1350, xidT),
			),
			tips: tipsN(4),
			want: []any{"A", "B", "C"},
		},
		{
			name: "the row without RS_ID arrives late, in keep mode, and later windows rebuild",
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rowInsert(1030, xidT, "B").withheldUntil(4), rsRow(1040, xidT, "C"),
				rsRow(1050, xidT, "D").withheldUntil(5),
				rowCommit(1650, xidT),
			),
			tips: tipsN(7),
			want: []any{"A", "B", "C", "D"},
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				// Windows 5 to 7 reset it.
				assert.GreaterOrEqual(t, cc.rollbacks, 4)
			},
		},
	})
}

// TestKeepLOBTransactions checks that a transaction with LOB state is reset
// and rebuilt in every window, and that one that gains LOB state while it is
// kept is reset from the next window on.
func TestKeepLOBTransactions(t *testing.T) {
	lobInsert := func(scn uint64) scriptRow {
		return rowLOBInsert(scn, xidT).withRS(fmt.Sprintf(" 0x000027.%08x.0010 ", scn), 0)
	}
	scenarios := []keepScenario{
		{
			name:    "LOB state from the first window",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1015, xidT, "A"),
				lobInsert(1020), rowLocator(1030, xidT), rowLobWrite(1040, xidT, "hello", 1),
				rowLobWrite(1050, xidT, "world", 6), rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "42"},
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				assert.Equal(t, 4, cc.rollbacks, "reset in every replay window")
				assert.Equal(t, "helloworld", r.pub.messages[1].Data.(map[string]any)["DOC"])
			},
		},
		{
			name:    "LOB write revealed late",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT),
				lobInsert(1020), rowLocator(1030, xidT), rowLobWrite(1040, xidT, "hello", 1),
				rowLobWrite(1050, xidT, "world", 6).withheldUntil(4), rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"42"},
			check: func(t *testing.T, r *cycleRig, _ *countingCache) {
				assert.Equal(t, "helloworld", r.pub.messages[0].Data.(map[string]any)["DOC"])
			},
		},
		{
			name:    "a kept transaction gains LOB state",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"),
				lobInsert(1040).withheldUntil(4), rowLocator(1050, xidT).withheldUntil(4), rowLobWrite(1060, xidT, "hello", 1).withheldUntil(4),
				rowCommit(1650, xidT),
			),
			tips: tipsN(7),
			want: []any{"A", "B", "42"},
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				// Reset by window 2, kept by windows 3 and 4, where it gains LOB
				// state, and reset by windows 5 to 7.
				assert.Equal(t, 1+3, cc.rollbacks)
				assert.Equal(t, "hello", r.pub.messages[2].Data.(map[string]any)["DOC"])
			},
		},
		{
			name:    "a kept transaction gains LOB state and its COMMIT follows at once",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"),
				lobInsert(1040).withheldUntil(3), rowLocator(1050, xidT).withheldUntil(3), rowLobWrite(1060, xidT, "hello", 1).withheldUntil(3),
				rowCommit(1250, xidT),
			),
			tips: tipsN(3),
			want: []any{"A", "B", "42"},
		},
		{
			name:    "a kept transaction gains LOB state after a late row",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3),
				lobInsert(1040).withheldUntil(3), rowLocator(1050, xidT).withheldUntil(3), rowLobWrite(1060, xidT, "hello", 1).withheldUntil(3),
				rowCommit(1450, xidT),
			),
			tips: tipsN(5),
			want: []any{"A", "B", "42"},
		},
	}
	runKeepScenarios(t, scenarios)
}

// TestKeepFailedWindow checks a window that fails and is retried, for a kept
// transaction (the failure before, in the middle of and after its rows) and for
// the first replay, which resets it.
func TestKeepFailedWindow(t *testing.T) {
	var scenarios []keepScenario
	for _, after := range []int{0, 1, 2, 3, 4, 5} {
		scenarios = append(scenarios, keepScenario{
			name:   fmt.Sprintf("kept transaction, query fails after %d rows", after),
			rows:   lateMiddleRows(),
			tips:   tipsN(4),
			faults: map[int]queryFault{3: {after: after, err: errBoom}},
			want:   []any{"A", "B", "C", "D"},
		}, keepScenario{
			name:   fmt.Sprintf("first replay, query fails after %d rows", after),
			rows:   lateMiddleRows(),
			tips:   tipsN(4),
			faults: map[int]queryFault{2: {after: after, err: errBoom}},
			want:   []any{"A", "B", "C", "D"},
		}, keepScenario{
			name:   fmt.Sprintf("second keep window fails after %d rows", after),
			rows:   lateMiddleRows(),
			tips:   tipsN(5),
			faults: map[int]queryFault{4: {after: after, err: errBoom}},
			want:   []any{"A", "B", "C", "D"},
		})
	}
	for _, after := range []int{1, 3, 5} {
		scenarios = append(scenarios, keepScenario{
			name:   fmt.Sprintf("ORA-01368 in a kept window after %d rows", after),
			rows:   lateMiddleRows(),
			tips:   []uint64{1100, 1200, 1300, 1300, 1400},
			faults: map[int]queryFault{3: {after: after, err: ora01368()}},
			want:   []any{"A", "B", "C", "D"},
		}, keepScenario{
			name:   fmt.Sprintf("ORA-01368 in the first replay after %d rows", after),
			rows:   lateMiddleRows(),
			tips:   []uint64{1100, 1200, 1200, 1300, 1400},
			faults: map[int]queryFault{2: {after: after, err: ora01368()}},
			want:   []any{"A", "B", "C", "D"},
		})
	}
	scenarios = append(scenarios, keepScenario{
		name:   "failures in consecutive windows",
		rows:   lateMiddleRows(),
		tips:   tipsN(4),
		faults: map[int]queryFault{2: {after: 2, err: errBoom}, 3: {after: 3, err: errBoom}, 4: {after: 1, err: errBoom}},
		want:   []any{"A", "B", "C", "D"},
	})
	runKeepScenarios(t, scenarios)
}

// TestKeepMaxTransactionEvents checks that max_transaction_events counts the
// rows a transaction buffers, not the rows it reads again.
func TestKeepMaxTransactionEvents(t *testing.T) {
	runKeepScenarios(t, []keepScenario{
		{
			name:      "just under the limit, open for many windows",
			maxEvents: 4,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"), rsRow(1050, xidT, "D"),
				rowCommit(1950, xidT),
			),
			tips: tipsN(10),
			want: []any{"A", "B", "C", "D"},
		},
		{
			name:      "just under the limit, the last row is revealed in a keep window",
			maxEvents: 4,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"), rsRow(1050, xidT, "D").withheldUntil(5),
				rowCommit(1950, xidT),
			),
			tips: tipsN(10),
			want: []any{"A", "B", "C", "D"},
		},
		{
			name:      "over the limit in a keep window",
			maxEvents: 3,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"),
				rsRow(1050, xidT, "D").withheldUntil(4), rsRow(1060, xidT, "E").withheldUntil(4),
				rowCommit(1650, xidT),
			),
			tips:    tipsN(7),
			want:    nil,
			noIdeal: true,
			check: func(t *testing.T, r *cycleRig, cc *countingCache) {
				// Mined, rebuilt, then D is the fourth row. Nothing after.
				assert.Equal(t, 3+3+1, cc.adds)
				assert.NotContains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))
			},
		},
		{
			name:      "over the limit when first mined",
			maxEvents: 3,
			rows: rowsOf(
				rowStart(1010, xidT),
				rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"), rsRow(1050, xidT, "D"),
				rowCommit(1450, xidT),
			),
			tips:    tipsN(5),
			want:    nil,
			noIdeal: true,
			check: func(t *testing.T, _ *cycleRig, cc *countingCache) {
				assert.Equal(t, 4, cc.adds, "dropped once, its later windows read nothing of it")
			},
		},
	})
}

// TestKeepMaxTransactionAge checks that a kept transaction over
// max_transaction_age is discarded, with everything the reader knew of it.
func TestKeepMaxTransactionAge(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			cc := &countingCache{}
			o.wrap = cc.wrap
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			r.script(
				rowStart(1010, xidT).at(0),
				rsRow(1020, xidT, "A").at(0), rsRow(1030, xidT, "B").at(0), rsRow(1250, xidT, "C").at(0),
				rowStart(1500, xidU).at(10*time.Minute), rowCommit(1510, xidU).at(10*time.Minute), // moves the clock
				rsRow(1600, xidT, "D").at(10*time.Minute),
				rowCommit(1750, xidT).at(10*time.Minute),
			)
			r.mustCycle(1100)
			r.mustCycle(1200)
			r.mustCycle(1300) // keep
			assert.Equal(t, 1, cc.rollbacks)
			assert.Empty(t, r.logs.discardWarnings())
			r.mustCycle(1400)
			r.mustCycle(1550) // the clock is ten minutes ahead
			r.mustCycle(1650)
			assert.Len(t, r.logs.discardWarnings(), 1)
			assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
			requireNoTransactions(t, r.lm.txnCache, xidT)
			assert.NotContains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))
			adds := cc.adds
			r.mustCycle(1800)
			assert.Equal(t, adds, cc.adds, "nothing of it is added again")
			assert.Empty(t, r.pub.messages)
			assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "the COMMIT clears the mark")
			assertClean(t, r)
		})
	}
}

// TestKeepEnds checks ROLLBACK and COMMIT of a kept transaction, and an XID
// that is used again.
func TestKeepEnds(t *testing.T) {
	runKeepScenarios(t, []keepScenario{
		{
			name: "ROLLBACK of a kept transaction",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowRollback(1450, xidT),
			),
			tips: tipsN(5),
			want: nil,
		},
		{
			name: "ROLLBACK in the window that reveals a late row",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowRollback(1250, xidT),
			),
			tips: tipsN(3),
			want: nil,
		},
		{
			name: "XID used again after a COMMIT",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowCommit(1250, xidT).withheldUntil(3),
				rowStart(1260, xidT), rsRow(1270, xidT, "C"), rowCommit(1450, xidT),
			),
			tips:    tipsN(5),
			want:    []any{"A", "B", "C"},
			noIdeal: true,
		},
		{
			name: "XID used again after a ROLLBACK",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowRollback(1250, xidT).withheldUntil(3),
				rowStart(1260, xidT), rsRow(1270, xidT, "C"), rowCommit(1450, xidT),
			),
			tips:    tipsN(5),
			want:    []any{"C"},
			noIdeal: true,
		},
	})
}

// TestKeepRestart checks a durable cache that holds the rows of a previous
// process: they are dropped when the START is mined again, nothing is
// duplicated.
func TestKeepRestart(t *testing.T) {
	rows := rowsOf(
		rowStart(1010, xidT),
		rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1050, xidT, "C").withheldUntil(2),
		rowCommit(1450, xidT),
	)
	res, _ := newFlakyCacheResources(t)
	o := rigOpts{
		cacheName: "connect cache resource", strategy: WindowStrategySCNWindow,
		newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
	}
	before := o.newRig(t)
	before.script(rows[:3]...)
	before.mustCycle(1100)
	require.Equal(t, uint64(1009), before.checkpoint())

	cc := &countingCache{}
	o.wrap = cc.wrap
	r := o.newRig(t)
	r.script(rows...)
	r.lm.currentSCN = 1009 // resumes from the checkpoint
	// Its START is mined again, which drops what the old process buffered, and
	// the rows are buffered from redo.
	r.mustCycle(1100)
	assert.Zero(t, cc.rollbacks)
	txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
	require.NoError(t, err)
	require.NotNil(t, txn)
	assert.Len(t, txn.Events, 2, "only the rows the new process mined")

	r.mustCycle(1200)
	assert.Equal(t, 1, cc.rollbacks, "the first replay of the new process resets the transaction")
	txn, err = r.lm.txnCache.GetTransaction(t.Context(), xidT)
	require.NoError(t, err)
	require.NotNil(t, txn)
	assert.Len(t, txn.Events, 3, "and rebuilds it from redo")
	adds := cc.adds
	for i := range 2 {
		r.mustCycle(1300 + uint64(i)*100)
	}
	assert.Equal(t, 1, cc.rollbacks)
	assert.Equal(t, adds, cc.adds, "later windows keep it")
	assert.Empty(t, r.pub.messages)
	r.mustCycle(1500)
	assert.Equal(t, []any{"A", "B", "C"}, r.ids())
	assertClean(t, r)
}

// TestKeepRestartCommitInFirstWindow checks a restart with a durable cache when
// the first window has the COMMIT of a transaction that the previous process
// had buffered. No replay resets the transaction before it is published, so the
// rows of the previous process must already be gone.
func TestKeepRestartCommitInFirstWindow(t *testing.T) {
	rows := rowsOf(rowStart(1010, xidT), rsRow(1050, xidT, "A"), rowCommit(1080, xidT))
	for _, lob := range []bool{false, true} {
		t.Run(fmt.Sprintf("lob=%t", lob), func(t *testing.T) {
			res, _ := newFlakyCacheResources(t)
			o := rigOpts{
				cacheName: "connect cache resource", strategy: WindowStrategySCNWindow, lob: lob,
				newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
			}
			before := o.newRig(t)
			before.script(rows...)
			before.mustCycle(1060)
			require.Empty(t, before.pub.messages)
			require.Equal(t, uint64(1009), before.checkpoint())

			r := o.newRig(t)
			r.script(rows...)
			r.lm.currentSCN = 1009 // resumes from the checkpoint
			r.mustCycle(1100)
			r.mustCycle(1200)
			assert.Equal(t, []any{"A"}, r.ids())
			assertClean(t, r)
		})
	}
}

// TestKeepUnfilteredQuery checks a replay set too big for an XID IN list while
// a transaction is kept: rows of other transactions at or below the processed
// SCN are skipped and the kept transaction still merges.
func TestKeepUnfilteredQuery(t *testing.T) {
	for _, o := range rigVariants(false) {
		t.Run(o.name(), func(t *testing.T) {
			cc := &countingCache{}
			o.wrap = cc.wrap
			r := o.newRig(t)
			for i := range maxReplayTxnFilter + 1 {
				r.script(rowStart(2000+uint64(i), sqlredo.TransactionID(fmt.Sprintf("2.1.%d", i+1)).String()))
			}
			r.script(
				rowStart(2600, xidT), rsRow(2610, xidT, "A"), rsRow(2620, xidT, "B").withheldUntil(3), rsRow(2630, xidT, "C"),
				rowStart(2700, xidU), rowInsert(2710, xidU, "u"), rowCommit(2720, xidU),
				rsRow(3150, xidT, "D"), rowCommit(3250, xidT),
			)
			r.mustCycle(3000)
			assert.Equal(t, []any{"u"}, r.ids())
			r.mustCycle(3100) // first replay
			r.mustCycle(3200) // keep
			q := r.calls[2]
			assert.False(t, q.filtered)
			assert.Contains(t, q.servedSCNs(), uint64(2710), "the rows of U are returned")
			assert.Contains(t, q.servedSCNs(), uint64(2630), "and the rows of T")
			assert.Equal(t, []any{"u"}, r.ids(), "U is not processed again")
			adds := cc.adds
			r.mustCycle(3300)
			assert.Equal(t, adds, cc.adds, "nothing of T is added again")
			assert.Equal(t, []any{"u", "A", "B", "C", "D"}, r.ids())
			assert.Len(t, r.lm.openTxns, maxReplayTxnFilter+1)
		})
	}
}

// TestRowKey pins the row hash.
func TestRowKey(t *testing.T) {
	ev := func(rs string, valid bool, ssn int64, ssnValid bool) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{RSID: sql.NullString{String: rs, Valid: valid}, SSN: sql.NullInt64{Int64: ssn, Valid: ssnValid}}
	}
	const rs = "0x000027.00001a33.0010"
	key := rowKey(ev(rs, true, 1, true))
	assert.NotZero(t, key)
	assert.Equal(t, key, rowKey(ev("  "+rs+" \t", true, 1, true)), "padding is trimmed")
	assert.NotEqual(t, key, rowKey(ev(rs, true, 2, true)), "SSN differs")
	assert.NotEqual(t, key, rowKey(ev("0x000027.00001a33.0011", true, 1, true)), "RS_ID differs")
	assert.NotZero(t, rowKey(ev(rs, true, 0, false)), "no SSN")
	assert.Zero(t, rowKey(ev("", false, 1, true)), "NULL RS_ID")
	assert.Zero(t, rowKey(ev("", true, 1, true)), "empty RS_ID")
	assert.Zero(t, rowKey(ev("   \t ", true, 1, true)), "blank RS_ID")
	assert.Equal(t, rowKey(ev(rs, true, 0, true)), rowKey(ev(rs, true, 0, true)))
	// Never 0 for a row that has an RS_ID.
	for i := range 20_000 {
		assert.NotZero(t, rowKey(ev(fmt.Sprintf("0x%06x.%08x.%04x", i, i*7, i%17), true, int64(i%5), i%2 == 0)))
	}
}

// TestRowKeyDoesNotAllocate checks the skip path of a buffered row.
func TestRowKeyDoesNotAllocate(t *testing.T) {
	e := &sqlredo.RedoEvent{
		RSID: sql.NullString{String: " 0x000027.00001a33.0010 ", Valid: true},
		SSN:  sql.NullInt64{Int64: 3, Valid: true},
	}
	assert.Zero(t, testing.AllocsPerRun(100, func() { _ = rowKey(e) }))

	st := &openTxn{keep: true, indexed: true}
	for i := range 50 {
		st.rows = append(st.rows, rowRef{key: uint64(i + 1), slot: uint32(i)})
	}
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		st.cursor = 0
		_, _ = st.matchBuffered(40)
	}))
}

// TestKeepSkippedRowDoesNotAllocate checks processRedoEvent for a row that is
// already buffered.
func TestKeepSkippedRowDoesNotAllocate(t *testing.T) {
	for cacheName, newCache := range newTestCaches() {
		t.Run(cacheName, func(t *testing.T) {
			lm, _, cache := newMinerWithCache(t, newCache(0), false)
			mk := func(scn uint64, id string) *sqlredo.RedoEvent {
				ev := ckptInsert(scn, "T", id)
				ev.RSID = sql.NullString{String: fmt.Sprintf(" 0x000027.%08x.0010 ", scn), Valid: true}
				ev.Timestamp = t0
				return ev
			}
			ctx := t.Context()
			require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(100, "T"), 0)))
			rows := []*sqlredo.RedoEvent{mk(101, "a"), mk(102, "b"), mk(103, "c")}
			for _, row := range rows {
				require.NoError(t, lm.processRedoEvent(ctx, row))
			}
			lm.currentSCN = 200
			replay, err := lm.planLOBReplay(ctx) // the first replay: resets
			require.NoError(t, err)
			require.NotNil(t, replay)
			feedThroughReplay(t, lm, replay, rows...)
			lm.lobReplay = nil
			replay, err = lm.planLOBReplay(ctx) // keeps
			require.NoError(t, err)
			require.NotNil(t, replay)
			st := lm.openTxns["T"]
			require.True(t, st.keep)

			allocs := testing.AllocsPerRun(100, func() {
				st.cursor = 0
				for _, row := range rows {
					_ = lm.processRedoEvent(ctx, row)
				}
			})
			assert.Zero(t, allocs)
			txn, err := cache.GetTransaction(ctx, "T")
			require.NoError(t, err)
			assert.Len(t, txn.Events, 3)
		})
	}
}

// TestKeepRandomised runs random transactions through random windows, with
// rows withheld and revealed late and failing queries, and checks that every
// row is published exactly once, in redo order, whatever the windows were.
func TestKeepRandomised(t *testing.T) {
	for _, o := range allVariants() {
		for seed := int64(1); seed <= 40; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", o.name(), seed), func(t *testing.T) {
				rng := rand.New(rand.NewSource(seed))
				const (
					windows   = 9
					maxHidden = 6
				)
				// Rows take distinct SCNs in (1000, 1700].
				scns := rng.Perm(690)
				next := 0
				pick := func() uint64 { next++; return rigBase + 10 + uint64(scns[next-1]) }

				type txnPlan struct {
					xid      string
					rows     []scriptRow
					want     []string
					rollback bool
				}
				var plans []txnPlan
				var all []scriptRow
				for i := range 2 + rng.Intn(3) {
					xid := fmt.Sprintf("3.1.%d", i+1)
					nrows := 1 + rng.Intn(7)
					sc := make([]uint64, 0, nrows+2)
					for range nrows + 2 {
						sc = append(sc, pick())
					}
					slices.Sort(sc)
					plan := txnPlan{xid: xid, rollback: rng.Intn(5) == 0}
					plan.rows = append(plan.rows, rowStart(sc[0], xid))
					groupRS, groupN := "", 0
					for j := range nrows {
						id := fmt.Sprintf("%s/%d", xid, j)
						var row scriptRow
						switch {
						case groupN > 0:
							// The rest of a bulk record, which is never withheld
							// in the middle: its late rows are only the last ones.
							row = groupRow(sc[j+1], xid, id, groupRS, 3)
							groupN--
						case rng.Intn(6) == 0:
							groupRS = fmt.Sprintf(" 0x000027.%08x.0010 ", sc[j+1])
							groupN = rng.Intn(3)
							row = groupRow(sc[j+1], xid, id, groupRS, 3)
						case rng.Intn(8) == 0:
							row = rowInsert(sc[j+1], xid, id) // no RS_ID
						default:
							row = rsRow(sc[j+1], xid, id)
						}
						if rng.Intn(3) == 0 {
							row = row.withheldUntil(2 + rng.Intn(maxHidden-1))
						}
						plan.rows = append(plan.rows, row)
						plan.want = append(plan.want, id)
					}
					// A bulk record keeps its rows together, so a late row of
					// one is only ever a trailing one.
					for j := 1; j < len(plan.rows); j++ {
						if plan.rows[j].hide != 0 && j+1 < len(plan.rows) && plan.rows[j+1].hasRS && plan.rows[j].hasRS && plan.rows[j+1].rs == plan.rows[j].rs && plan.rows[j+1].ssn == plan.rows[j].ssn {
							plan.rows[j].hide = 0
						}
					}
					maxHide := 0
					for _, row := range plan.rows {
						maxHide = max(maxHide, row.hide)
					}
					end := rowCommit(sc[nrows+1], xid)
					if plan.rollback {
						end = rowRollback(sc[nrows+1], xid)
					}
					end.hide = maxHide
					plan.rows = append(plan.rows, end)
					plans = append(plans, plan)
					all = append(all, plan.rows...)
				}

				cc := &countingCache{}
				o.wrap = cc.wrap
				r := o.newRig(t)
				r.script(all...)
				if rng.Intn(2) == 0 {
					r.fail(2+rng.Intn(5), rng.Intn(10), errBoom)
				}
				for w := range windows {
					tip := rigBase + uint64(w+1)*100
					if err := r.cycle(tip); err != nil {
						require.ErrorIs(t, err, errBoom)
						require.NoError(t, r.cycle(tip))
					}
				}
				got := map[string][]string{}
				for _, m := range r.pub.messages {
					got[m.TransactionID] = append(got[m.TransactionID], m.Data.(map[string]any)["ID"].(string))
				}
				for _, plan := range plans {
					want := plan.want
					if plan.rollback {
						want = nil
					}
					assert.Equal(t, want, got[plan.xid], "seed %d, transaction %s", seed, plan.xid)
				}
				assertClean(t, r)
				if t.Failed() {
					for _, row := range all {
						t.Logf("seed %d: scn=%d xid=%s op=%d hide=%d rs=%q ssn=%d sql=%s", seed, row.scn, row.xid, row.op, row.hide, row.rs, row.ssn, row.sql)
					}
				}
			})
		}
	}
}
