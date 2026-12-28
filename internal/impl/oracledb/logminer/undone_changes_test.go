// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// undoneInsertRows is a transaction that inserts the rows 1, 2 and 3 and undoes
// the INSERT of row 2 before it commits.
func undoneInsertRows() []scriptRow {
	const rowID = "AAASLMAAAAAAAMbAAB"
	undone := rsRow(1020, xidT, "2")
	undone.rowID = rowID
	undo := scriptRow{
		scn: 1030, op: 2, xid: xidT, ts: defaultRowTime(1030),
		sql:   `delete from "S"."T" where ROWID = '` + rowID + `';`,
		rowID: rowID, rollback: 1,
	}.withRS(" 0x000027.00000406.0010 ", 0)
	return []scriptRow{
		rowStart(1005, xidT), rsRow(1010, xidT, "1"), undone, undo, rsRow(1040, xidT, "3"), rowCommit(1050, xidT),
	}
}

// TestUndoneChangeIsNotDelivered covers a transaction that undoes an INSERT and
// then commits, read in one window and in two. The transaction cache must keep
// what tells an undo row from a change.
func TestUndoneChangeIsNotDelivered(t *testing.T) {
	tests := []struct {
		name string
		tips []uint64
	}{
		{name: "one window", tips: []uint64{1100}},
		{name: "the window ends between the change and its undo", tips: []uint64{1025, 1100}},
	}
	for _, opts := range rigVariants() {
		for _, tc := range tests {
			t.Run(opts.name()+"/"+tc.name, func(t *testing.T) {
				r := opts.newRig(t)
				r.script(undoneInsertRows()...)
				for _, tip := range tc.tips {
					r.mustCycle(tip)
				}
				assert.Equal(t, []any{"1", "3"}, r.ids())
			})
		}
	}
}

// TestUndoneLOBWriteWithoutRow covers an undone LOB_WRITE that cannot be
// assigned to a row. Its undo row must not remove the committed write to the
// same column of another row.
func TestUndoneLOBWriteWithoutRow(t *testing.T) {
	undo := lobAt(lobTx(sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = EMPTY_CLOB();`), lobRS(3, 5, 0x10), 0)
	undo.Rollback.Int64 = 1
	msgs := lobValuesAllMsgs(t,
		// LogMiner can return the rows of a LOB change out of redo order.
		lobAt(lobWriteEv(0, "tx", "undone", 1), lobRS(3, 4, 0x10), 0),
		lobAt(lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("10")), lobRS(3, 1, 0x10), 0),
		lobAt(lobWriteEv(0, "tx", "kept", 1), lobRS(3, 2, 0x10), 0),
		undo,
	)
	assert.Equal(t, map[string][]lobValuesMsg{"10": {{"update", "kept", true}}}, msgs)
}

// TestUndoneChangeIsNotDeliveredAfterRestart covers a restart while the
// transaction is open, with a transaction cache that keeps its rows. The new
// process reads them again, so the cache holds them twice.
func TestUndoneChangeIsNotDeliveredAfterRestart(t *testing.T) {
	tests := []struct {
		name string
		tip  uint64
	}{
		{name: "before the undone change", tip: 1015},
		{name: "between the change and its undo", tip: 1025},
		{name: "after the undo", tip: 1035},
	}
	for _, opts := range rigVariants() {
		opts.cacheName = "durable cache"
		for _, tc := range tests {
			t.Run(opts.name()+"/"+tc.name, func(t *testing.T) {
				res, _ := newFlakyCacheResources(t)
				opts.newCache = func(int) TransactionCache { return newConnectCacheOver(res) }
				before := opts.newRig(t)
				before.script(undoneInsertRows()...)
				before.mustCycle(tc.tip)

				after := opts.newRig(t)
				after.script(undoneInsertRows()...)
				after.lm.currentSCN = before.checkpoint()
				after.mustCycle(1100)

				assert.Empty(t, before.ids(), "the transaction is still open")
				// Row 1 can be delivered twice, as delivery is at least once.
				ids := slices.Compact(after.ids())
				assert.Equal(t, []any{"1", "3"}, ids)
			})
		}
	}
}
