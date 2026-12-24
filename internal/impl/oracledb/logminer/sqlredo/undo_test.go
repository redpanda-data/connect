// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Row addresses of the undo tests. rowNone is what LogMiner returns when it
// does not know the address.
const (
	rowA    = "AAASLMAAAAAAAMbAAA"
	rowB    = "AAASLMAAAAAAAMbAAB"
	rowNone = "AAAAAAAAAAAAAAAAAA"
)

// undoRow is one LogMiner row of a transaction. The tests give the rows in redo
// order, one redo record each unless same is set.
type undoRow struct {
	rowID string
	sql   string
	undo  bool
	// same puts the row in the redo record of the row before it.
	same bool
}

// event parses the row as the change at the given redo record.
func (r undoRow) event(t *testing.T, record int) *DMLEvent {
	t.Helper()
	op := map[string]Operation{"insert": OpInsert, "update": OpUpdate, "delete": OpDelete}[strings.Fields(r.sql)[0]]
	ev, err := NewParser().RedoEventToDMLEvent(&RedoEvent{
		SQLRedo:    sql.NullString{String: r.sql, Valid: true},
		Operation:  op,
		SchemaName: sql.NullString{String: "S", Valid: true},
		TableName:  sql.NullString{String: strings.Split(r.sql, `"`)[3], Valid: true},
		RSID:       sql.NullString{String: undoRSID(record), Valid: true},
		SSN:        sql.NullInt64{Valid: true},
		RowID:      sql.NullString{String: r.rowID, Valid: true},
		Rollback:   sql.NullInt64{Int64: map[bool]int64{true: 1}[r.undo], Valid: true},
	})
	require.NoError(t, err)
	return &ev
}

// docResolver resolves the undo rows of a table whose DOC column is a LOB.
var docResolver = UndoResolver{
	IsLOB:         func(_, _, column string) bool { return column == "DOC" },
	LOBWritesRead: true,
}

func undoRSID(record int) string { return fmt.Sprintf("0x000001.%08x.0010", record) }

// redoOf returns the SQL of the events.
func redoOf(events []*DMLEvent) (redo []string) {
	for _, ev := range events {
		redo = append(redo, ev.SQLRedo)
	}
	return redo
}

// Rows of the undo tests, in the form that Oracle was seen to write. The undo
// rows are deleteA, deleteB, tagToA, tagToB and an insert.
const (
	insert1  = `insert into "S"."T"("ID","TAG") values ('1','a');`
	insert2  = `insert into "S"."T"("ID","TAG") values ('2','a');`
	tagAtoB  = `update "S"."T" set "TAG" = 'b' where "ID" = '1' and "TAG" = 'a';`
	tagBtoC  = `update "S"."T" set "TAG" = 'c' where "ID" = '1' and "TAG" = 'b';`
	tagBtoA  = `update "S"."T" set "TAG" = 'a' where "ID" = '1' and "TAG" = 'b';`
	tagToA   = `update "S"."T" set "TAG" = 'a';`
	tagToB   = `update "S"."T" set "TAG" = 'b';`
	delete1  = `delete from "S"."T" where "ID" = '1' and "TAG" = 'a';`
	deleteA  = `delete from "S"."T" where ROWID = '` + rowA + `';`
	deleteB  = `delete from "S"."T" where ROWID = '` + rowB + `';`
	otherRow = `insert into "S"."OTHER"("ID") values ('9');`
)

// TestUndoResolver covers the undo rows of a partial rollback.
func TestUndoResolver(t *testing.T) {
	const (
		tag2AtoB = `update "S"."T" set "TAG" = 'b' where "ID" = '2' and "TAG" = 'a';`
		tag2BtoC = `update "S"."T" set "TAG" = 'c' where "ID" = '2' and "TAG" = 'b';`
	)
	tests := []struct {
		name          string
		rows          []undoRow
		want          []string
		wantUnmatched int
	}{
		{
			name: "no undo row",
			rows: []undoRow{{rowID: rowA, sql: insert1}},
			want: []string{insert1},
		},
		{
			name: "insert",
			rows: []undoRow{{rowID: rowA, sql: insert1}, {rowID: rowB, sql: insert2}, {rowID: rowB, sql: deleteB, undo: true}},
			want: []string{insert1},
		},
		{
			name: "the latest of two updates of a row",
			rows: []undoRow{{rowID: rowA, sql: tagAtoB}, {rowID: rowA, sql: tagBtoC}, {rowID: rowA, sql: tagToB, undo: true}},
			want: []string{tagAtoB},
		},
		{
			name: "both updates of a row",
			rows: []undoRow{{rowID: rowA, sql: tagAtoB}, {rowID: rowA, sql: tagBtoC}, {rowID: rowA, sql: tagToB, undo: true}, {rowID: rowA, sql: tagToA, undo: true}},
		},
		{
			name: "delete",
			rows: []undoRow{{rowID: rowA, sql: delete1}, {rowID: rowA, sql: insert1, undo: true}, {rowID: rowA, sql: tagAtoB}},
			want: []string{tagAtoB},
		},
		{
			name: "a NULL old value",
			rows: []undoRow{
				{rowID: rowA, sql: `update "S"."T" set "TAG" = 'b' where "ID" = '1' and "TAG" IS NULL;`},
				{rowID: rowA, sql: `update "S"."T" set "TAG" = NULL;`, undo: true},
			},
		},
		{
			// The rows of one redo record can be undone in row order. Each undo
			// row must find its own change, not the committed one below it.
			name: "one update statement, undone in row order",
			rows: []undoRow{
				{rowID: rowA, sql: tagAtoB},
				{rowID: rowB, sql: tag2AtoB, same: true},
				{rowID: rowA, sql: tagBtoC},
				{rowID: rowB, sql: tag2BtoC, same: true},
				{rowID: rowA, sql: tagToB, undo: true},
				{rowID: rowB, sql: tagToB, undo: true, same: true},
			},
			want: []string{tagAtoB, tag2AtoB},
		},
		{
			name: "a row address used again",
			rows: []undoRow{{rowID: rowA, sql: insert1}, {rowID: rowA, sql: deleteA, undo: true}, {rowID: rowA, sql: insert2}},
			want: []string{insert2},
		},
		{
			// LogMiner returns no undo row for some tables, such as an
			// index-organized one.
			name: "a change without an undo row of its own",
			rows: []undoRow{{rowID: rowA, sql: insert1}, {rowID: rowB, sql: otherRow}, {rowID: rowA, sql: deleteA, undo: true}},
			want: []string{otherRow},
		},
		{
			name: "a change that was not read",
			rows: []undoRow{{rowID: rowB, sql: insert2}, {rowID: rowA, sql: tagToA, undo: true}},
			want: []string{insert2},
		},
		{
			name:          "a change of a row with an unknown address",
			rows:          []undoRow{{rowID: rowNone, sql: insert1}, {rowID: rowB, sql: otherRow}, {rowID: rowA, sql: deleteA, undo: true}},
			want:          []string{insert1, otherRow, deleteA},
			wantUnmatched: 1,
		},
		{
			name:          "an old value that does not match",
			rows:          []undoRow{{rowID: rowA, sql: tagAtoB}, {rowID: rowA, sql: tagToB, undo: true}},
			want:          []string{tagAtoB, tagToB},
			wantUnmatched: 1,
		},
		{
			// The undone change was not read. An older change of the row had the
			// same old value.
			name:          "an old value that only an earlier update had",
			rows:          []undoRow{{rowID: rowA, sql: tagAtoB}, {rowID: rowA, sql: tagBtoA}, {rowID: rowA, sql: tagToA, undo: true}},
			want:          []string{tagAtoB, tagBtoA, tagToA},
			wantUnmatched: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var events []*DMLEvent
			var record int
			for i, row := range tc.rows {
				if !row.same {
					record = i + 1
				}
				events = append(events, row.event(t, record))
			}
			before := slices.Clone(events)

			kept, unmatched := docResolver.Resolve(nil, events)

			assert.Equal(t, tc.want, redoOf(kept))
			assert.Equal(t, tc.wantUnmatched, unmatched)
			assert.Equal(t, before, events, "the events of the cache must not change")
		})
	}
}

// TestUndoResolverOutOfOrder checks that the redo position decides which change
// is undone, not the order in which LogMiner returned the rows. The events that
// stay keep the order they came in.
func TestUndoResolverOutOfOrder(t *testing.T) {
	undone := undoRow{rowID: rowA, sql: insert1}.event(t, 1)
	undo := undoRow{rowID: rowA, sql: deleteA, undo: true}.event(t, 2)
	committed := undoRow{rowID: rowA, sql: insert2}.event(t, 3)
	other := undoRow{rowID: rowB, sql: otherRow}.event(t, 4)

	kept, unmatched := docResolver.Resolve(nil, []*DMLEvent{other, committed, undo, undone})

	assert.Equal(t, []string{otherRow, insert2}, redoOf(kept))
	assert.Zero(t, unmatched)
}

// TestUndoResolverReadTwice covers rows that are in the transaction twice. A
// durable transaction cache keeps the rows of an open transaction over a
// restart, and the connector then reads them again. An undo row undoes a change,
// so every copy of the change must go.
func TestUndoResolverReadTwice(t *testing.T) {
	rows := []undoRow{
		{rowID: rowA, sql: tagAtoB},
		{rowID: rowA, sql: tagBtoC},
		{rowID: rowA, sql: tagToB, undo: true},
		{rowID: rowB, sql: insert2},
	}
	tests := []struct {
		name string
		// cached is the number of rows read before the restart.
		cached int
		want   []string
	}{
		{name: "the committed change", cached: 1, want: []string{tagAtoB, tagAtoB, insert2}},
		{name: "the undone change", cached: 2, want: []string{tagAtoB, tagAtoB, insert2}},
		{name: "the undo row", cached: 3, want: []string{tagAtoB, tagAtoB, insert2}},
		{name: "all rows", cached: 4, want: []string{tagAtoB, insert2, tagAtoB, insert2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var events []*DMLEvent
			for i, row := range rows[:tc.cached] {
				events = append(events, row.event(t, i))
			}
			for i, row := range rows {
				events = append(events, row.event(t, i))
			}

			kept, unmatched := docResolver.Resolve(nil, events)

			assert.Equal(t, tc.want, redoOf(kept))
			assert.Zero(t, unmatched)
		})
	}
}

// TestUndoResolverBulkDelete checks that rows of one redo record are not taken for
// copies of each other. The rows of a bulk DELETE have the same position and, in
// a table without a key, can have the same SQL.
func TestUndoResolverBulkDelete(t *testing.T) {
	events := []*DMLEvent{
		undoRow{rowID: rowA, sql: delete1}.event(t, 1),
		undoRow{rowID: rowB, sql: delete1}.event(t, 1),
		undoRow{rowID: rowB, sql: insert1, undo: true}.event(t, 2),
	}

	kept, unmatched := docResolver.Resolve(nil, events)

	assert.Equal(t, events[:1], kept)
	assert.Zero(t, unmatched)
}

// TestUndoResolverLOBReadTwice covers an undone INSERT of a row with a LOB that
// is in the transaction twice. The ROW_ID of the INSERT is unknown, as is the
// one of a committed INSERT before it, which must stay.
func TestUndoResolverLOBReadTwice(t *testing.T) {
	const (
		committed = `insert into "S"."T"("ID","TAG","DOC") values ('2','a',EMPTY_CLOB());`
		undone    = `insert into "S"."T"("ID","TAG","DOC") values ('1','a',EMPTY_CLOB());`
		inline    = `update "S"."T" set "DOC" = 'new' where "ID" = '1' and "TAG" = 'a';`
	)
	rows := []undoRow{
		{rowID: rowNone, sql: committed},
		{rowID: rowNone, sql: undone},
		{rowID: rowA, sql: inline},
		{rowID: rowA, sql: deleteA, undo: true},
	}
	for cached := range len(rows) + 1 {
		t.Run(fmt.Sprintf("%d rows read before the restart", cached), func(t *testing.T) {
			var events []*DMLEvent
			for i, row := range rows[:cached] {
				events = append(events, row.event(t, i))
			}
			for i, row := range rows {
				events = append(events, row.event(t, i))
			}

			kept, unmatched := docResolver.Resolve(nil, events)

			assert.Equal(t, []string{committed}, slices.Compact(redoOf(kept)))
			assert.Zero(t, unmatched)
		})
	}
}

// TestUndoResolverUnknownPosition checks that nothing is removed when an event
// has no RS_ID, as the redo order is then not known.
func TestUndoResolverUnknownPosition(t *testing.T) {
	change := undoRow{rowID: rowA, sql: insert1}.event(t, 1)
	change.RSID = ""
	events := []*DMLEvent{change, undoRow{rowID: rowA, sql: deleteA, undo: true}.event(t, 2)}

	kept, unmatched := docResolver.Resolve(nil, events)

	assert.Equal(t, events, kept)
	assert.Equal(t, 1, unmatched)
}

// TestUndoResolverLOB covers the undo rows of changes that write the LOB column
// DOC. LogMiner reports such a change as several rows and hides its ROW_ID.
func TestUndoResolverLOB(t *testing.T) {
	const (
		docInline = `update "S"."T" set "DOC" = 'new' where "ID" = '1' and "TAG" = 'a';`
		docToOld  = `update "S"."T" set "DOC" = 'old';`
		docEmpty  = `update "S"."T" set "DOC" = EMPTY_CLOB();`
		lobInsert = `insert into "S"."T"("ID","TAG","DOC") values ('1','a',EMPTY_CLOB());`
	)
	// lobRow is an undoRow, or a write of text to DOC of the row ID = 1 after a
	// LOB locator of its own.
	type lobRow struct {
		undoRow
		text   string
		offset int64
	}
	row := func(rowID, sql string) lobRow { return lobRow{rowID: rowID, sql: sql} }
	undo := func(sql string) lobRow { return lobRow{rowID: rowA, sql: sql, undo: true} }
	write := func(text string, offset int64) lobRow { return lobRow{text: text, offset: offset} }
	tests := []struct {
		name          string
		rows          []lobRow
		lobWritesOff  bool
		want          []string
		wantDoc       any
		wantUnmatched int
	}{
		{
			name: "insert and its inline value",
			rows: []lobRow{row(rowNone, insert2), row(rowNone, lobInsert), row(rowA, docInline), undo(deleteA)},
			want: []string{insert2},
		},
		{
			name: "insert and its writes",
			rows: []lobRow{row(rowNone, lobInsert), write("new", 1), undo(deleteA)},
		},
		{
			// The INSERT has no known address, and the change above it is not a
			// part of it, so it can be another row.
			name:          "insert below another change",
			rows:          []lobRow{row(rowNone, lobInsert), row(rowB, otherRow), undo(deleteA)},
			want:          []string{lobInsert, otherRow, deleteA},
			wantUnmatched: 1,
		},
		{
			name: "inline value",
			rows: []lobRow{row(rowA, tagAtoB), row(rowA, docInline), undo(docToOld)},
			want: []string{tagAtoB},
		},
		{
			name: "inline value, with a NULL column in the undo row",
			rows: []lobRow{row(rowA, docInline), undo(`update "S"."T" set "DOC" = 'old', "N1" = NULL;`)},
		},
		{
			name: "value that was NULL",
			rows: []lobRow{row(rowA, docInline), undo(`update "S"."T" set "ID" = '1', "TAG" = 'a';`)},
		},
		{
			name: "update of a column and an inline value",
			rows: []lobRow{
				row(rowNone, tagAtoB),
				row(rowA, `update "S"."T" set "DOC" = 'new' where "ID" = '1' and "TAG" = 'b';`),
				undo(`update "S"."T" set "TAG" = 'a', "DOC" = 'old';`),
			},
		},
		{
			name:    "the second of two writes",
			rows:    []lobRow{write("kept", 1), write("undone", 5), undo(docEmpty), write("too", 5)},
			wantDoc: "kepttoo",
		},
		{
			name:          "write below a committed change",
			rows:          []lobRow{write("kept", 1), row(rowA, tagAtoB), undo(docEmpty)},
			want:          []string{tagAtoB},
			wantDoc:       "kept",
			wantUnmatched: 1,
		},
		{
			// The undone write was not read, and the committed UPDATE looks the
			// same as it.
			name:         "write with lob_enabled off",
			rows:         []lobRow{row(rowA, docInline), undo(docEmpty)},
			lobWritesOff: true,
			want:         []string{docInline},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			acc := locAcc(rowMap{"ID": "1"})
			state := stateOf(acc)
			var events []*DMLEvent
			for i, row := range tc.rows {
				if row.text == "" {
					events = append(events, row.event(t, i+1))
					continue
				}
				acc.SetLocator(undoRSID(i+1), 0)
				acc.AddFragmentAt(row.offset, []byte(row.text), undoRSID(i+1), 0)
			}
			resolver := docResolver
			resolver.LOBWritesRead = !tc.lobWritesOff

			kept, unmatched := resolver.Resolve(state, events)

			assert.Equal(t, tc.want, redoOf(kept))
			assert.Equal(t, tc.wantUnmatched, unmatched)
			var doc any
			for _, acc := range state.Accumulators {
				doc = acc.Assemble()
			}
			assert.Equal(t, tc.wantDoc, doc)
		})
	}
}

// TestUndoResolverWritesWithoutLocator checks that an undo row removes no LOB
// write when the writes have no locator, or were read before it. It is then not
// known which writes the undone change made.
func TestUndoResolverWritesWithoutLocator(t *testing.T) {
	for name, setLocator := range map[string]func(*LobAccumulator){
		"no locator":    func(*LobAccumulator) {},
		"later locator": func(acc *LobAccumulator) { acc.SetLocator(undoRSID(3), 0) },
	} {
		t.Run(name, func(t *testing.T) {
			acc := locAcc(rowMap{"ID": "1"})
			setLocator(acc)
			acc.AddFragmentAt(1, []byte("one"), undoRSID(1), 0)
			acc.AddFragmentAt(4, []byte("two"), undoRSID(2), 0)
			undo := undoRow{rowID: rowA, sql: `update "S"."T" set "DOC" = EMPTY_CLOB();`, undo: true}.event(t, 4)

			kept, unmatched := docResolver.Resolve(stateOf(acc), []*DMLEvent{undo})

			assert.Empty(t, kept)
			assert.Equal(t, 1, unmatched)
			assert.Equal(t, "onetwo", acc.Assemble())
		})
	}
}

// TestUndoResolverRestoresTrimmedLOB checks that a LOB_TRIM that was undone
// gives back the text it cut.
func TestUndoResolverRestoresTrimmedLOB(t *testing.T) {
	acc := locAcc(rowMap{"ID": "1"})
	acc.SetLocator(undoRSID(1), 0)
	acc.AddFragmentAt(1, []byte("committed"), undoRSID(1), 1)
	acc.SetLocator(undoRSID(2), 0)
	acc.TrimToAt(3, undoRSID(2), 1)
	undo := undoRow{rowID: rowA, sql: `update "S"."T" set "DOC" = EMPTY_CLOB();`, undo: true}.event(t, 3)

	kept, unmatched := docResolver.Resolve(stateOf(acc), []*DMLEvent{undo})

	assert.Empty(t, kept)
	assert.Zero(t, unmatched)
	assert.Equal(t, "committed", acc.Assemble())
}
