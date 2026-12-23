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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

// recoveredRowLine is the debug line a replay writes for a row the first pass
// missed. Measurements count it, so the wording is stable.
const recoveredRowLine = "Re-read recovered a row the first pass missed"

// metricsRig returns the rig options with a metrics recorder wired in.
func metricsRig(t *testing.T, o rigOpts) (rigOpts, *servicetest.MetricsRecorder) {
	t.Helper()
	res, rec := servicetest.NewMetricsResources(t, service.NewEnvironment(), nil)
	o.metrics = res.Metrics()
	return o, rec
}

// recoveredCount reads the recovered rows counter for one kind of transaction.
func recoveredCount(rec *servicetest.MetricsRecorder, kind string) int64 {
	return rec.Counter(recoveredRowsMetricName, kind)
}

func recoveredLines(r *cycleRig) []string {
	return r.logs.lines(slog.LevelDebug, recoveredRowLine)
}

// TestRecoveredRowLog checks which rows of a replay are logged as recovered:
// those that a window adds at or below the position it started from, to a
// transaction whose buffered rows are known.
func TestRecoveredRowLog(t *testing.T) {
	scenarios := []struct {
		name string
		rows []scriptRow
		tips []uint64
		want []any
		// logged is the expected log lines.
		logged []string
		// eventless and withRows are the expected counter values.
		eventless, withRows int64
	}{
		{
			name: "eventless transaction whose first row is withheld",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s))",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction whose first row has no RS_ID",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s))",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction whose row is withheld for two windows",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(3), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1200 (transaction had 0 buffered row(s))",
			},
			eventless: 1,
		},
		{
			name: "second row withheld",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1200 (transaction had 1 buffered row(s))",
			},
			withRows: 1,
		},
		{
			name: "every re-mined row was buffered",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "new redo for an eventless transaction",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1150, xidT, "A"), rsRow(1250, xidT, "B"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B"},
		},
		{
			name: "new redo for a merging transaction",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1250, xidT, "B"), rsRow(1350, xidT, "C"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "reset with buffered rows",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
		},
		{
			name: "transaction reset in every window",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A"), rowInsert(1030, xidT, "B").withheldUntil(3), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
		},
	}
	for _, sc := range scenarios {
		for _, o := range allVariants() {
			t.Run(sc.name+"/"+o.name(), func(t *testing.T) {
				o, rec := metricsRig(t, o)
				r := o.newRig(t)
				r.script(sc.rows...)
				for _, tip := range sc.tips {
					r.mustCycle(tip)
				}
				assert.Equal(t, sc.want, r.ids())
				assert.Equal(t, sc.logged, recoveredLines(r))
				assert.Equal(t, sc.eventless, recoveredCount(rec, recoveredInEventless))
				assert.Equal(t, sc.withRows, recoveredCount(rec, recoveredInWithRows))
				assertClean(t, r)
			})
		}
	}
}

// TestRecoveredRowLogAfterRestart checks that the rows a restarted reader
// rebuilds are not logged: it re-mines from the checkpoint, so they lie above
// its position.
func TestRecoveredRowLogAfterRestart(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			o, rec := metricsRig(t, o)
			r := o.newRig(t)
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(3), rowCommit(1350, xidT))
			r.mustCycle(1100)
			r.mustCycle(1200)
			require.Empty(t, recoveredLines(r))
			checkpoint := r.checkpoint()
			require.Equal(t, uint64(1009), checkpoint)

			// A new reader over the same cache, resuming from the checkpoint.
			restarted := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, r.pub, r.lm.cfg, r.lm.txnCache, service.MockResources().Metrics(), r.logs.logger())
			restarted.lobColTypes = r.lm.lobColTypes
			restarted.currentSCN = checkpoint
			t.Cleanup(func() { _ = restarted.Close() })
			r.lm = restarted

			r.mustCycle(1300)
			r.mustCycle(1400)
			assert.Equal(t, []any{"A"}, r.ids())
			assert.Empty(t, recoveredLines(r))
			assert.Zero(t, recoveredCount(rec, recoveredInEventless)+recoveredCount(rec, recoveredInWithRows))
		})
	}
}

// TestRecoveredRowLogCarriedOver checks that a replay retried after a failed
// window does not log a recovered row twice.
func TestRecoveredRowLogCarriedOver(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			o, rec := metricsRig(t, o)
			r := o.newRig(t)
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT))
			// The second contents query fails once it served the START and A.
			r.fail(2, 2, errBoom)
			r.mustCycle(1100)
			require.ErrorIs(t, r.cycle(1200), errBoom)
			for _, tip := range []uint64{1200, 1300, 1400} {
				r.mustCycle(tip)
			}
			assert.Equal(t, []any{"A"}, r.ids())
			assert.Len(t, recoveredLines(r), 1, "the row is logged by the window that recovered it only")
			assert.Equal(t, int64(1), recoveredCount(rec, recoveredInEventless))
			assert.Zero(t, recoveredCount(rec, recoveredInWithRows))
		})
	}
}
