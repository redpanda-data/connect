// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
				r.lm.lobColTypes = nil
				r.script(undoneInsertRows()...)
				for _, tip := range tc.tips {
					r.mustCycle(tip)
				}
				assert.Equal(t, []any{"1", "3"}, r.ids())
			})
		}
	}
}

// TestUndoneChangeOfLOBTable checks that a transaction with a change to a table
// with a LOB column is delivered with its undone changes. They are not matched
// yet for such a table.
func TestUndoneChangeOfLOBTable(t *testing.T) {
	r := rigVariants()[0].newRig(t)
	r.script(undoneInsertRows()...)
	r.mustCycle(1100)
	assert.Equal(t, []any{"1", "2", nil, "3"}, r.ids())
}
