// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allColumnsOpts marks every table as having ALL COLUMNS logging.
var allColumnsOpts = RowOptions{AllColumns: func(_, _ string) bool { return true }}

// TestTxnRowsAllColumnsSkipsSubsetLookups checks that under ALL COLUMNS logging
// a column missing from a WHERE clause is NULL and not unlogged: on a table
// without a key, an UPDATE of the committed row where A = 1 and B IS NULL logs
// {A: 1}, and must not bind to the transaction's own row A = 1, B = x.
func TestTxnRowsAllColumnsSkipsSubsetLookups(t *testing.T) {
	build := func() (events []*DMLEvent, insert, committed *DMLEvent) {
		insert = rowInsert(rowMap{"A": "1", "B": "x", "DOC": []byte{}})
		// Makes A and B the DML columns of the table.
		other := rowUpdate(rowMap{"A": "2", "B": "y"}, rowMap{"C": "z"})
		committed = rowUpdate(rowMap{"A": "1"}, rowMap{"DOC": "committed"})
		return []*DMLEvent{insert, other, committed}, insert, committed
	}

	t.Run("ALL COLUMNS gives the UPDATE a row of its own", func(t *testing.T) {
		events, insert, committed := build()
		rows := ResolveRowsWith(nil, events, allColumnsOpts)

		assert.NotEqual(t, rowOf(t, rows, insert), rowOf(t, rows, committed))
		merged, _ := MergeFinalInlineLOBValuesByRow(rows, committed, rowMap{"DOC": "committed"}, nil)
		assert.False(t, merged, "the committed row's value must not reach the other row's INSERT")
		assert.Equal(t, []byte{}, insert.Data["DOC"])
	})

	t.Run("key-only logging binds it to the row having A = 1", func(t *testing.T) {
		events, insert, committed := build()
		rows := ResolveRows(nil, events)

		assert.Equal(t, rowOf(t, rows, insert), rowOf(t, rows, committed))
	})

	t.Run("only the tables with ALL COLUMNS skip the lookups", func(t *testing.T) {
		events, insert, committed := build()
		opts := RowOptions{AllColumns: func(_, table string) bool { return table == "OTHER" }}
		rows := ResolveRowsWith(nil, events, opts)

		assert.Equal(t, rowOf(t, rows, insert), rowOf(t, rows, committed), "table T is key-only")
	})

	t.Run("a state carries the options", func(t *testing.T) {
		events, insert, committed := build()
		state := NewTxnLOBState()
		state.SetRowOptions(allColumnsOpts)
		rows := ResolveRows(state, events)

		assert.NotEqual(t, rowOf(t, rows, insert), rowOf(t, rows, committed))
	})

	t.Run("locators of ALL COLUMNS tables skip the lookups", func(t *testing.T) {
		insert := rowInsert(rowMap{"A": "1", "B": "x"})
		other := locAcc(rowMap{"A": "2", "B": "y"}).write(1, 1, "other")
		partial := locAcc(rowMap{"A": "1"}).write(2, 1, "partial")
		events := []*DMLEvent{insert}

		rows := ResolveRows(stateOf(other, partial), events)
		assert.True(t, rows.sameRow(partial, insert), "key-only: the locator finds the INSERT")

		state := stateOf(other, partial)
		state.SetRowOptions(allColumnsOpts)
		rows = ResolveRows(state, events)
		assert.False(t, rows.sameRow(partial, insert), "ALL COLUMNS: a locator of A alone is another row")
	})
}

// subsetShape is the shape that made resolving rows quadratic: one UPDATE whose
// WHERE has ID, TAG and NOTE, then n UPDATEs of other rows whose WHERE has ID
// and TAG only. Each of them misses the exact lookup.
func subsetShape(n int) []*DMLEvent {
	events := make([]*DMLEvent, 0, n+1)
	events = append(events, rowUpdate(rowMap{"ID": "0", "TAG": "t0", "NOTE": "n"}, rowMap{"NOTE": "x"}))
	for i := 1; i <= n; i++ {
		events = append(events, rowUpdate(rowMap{"ID": fmt.Sprint(i), "TAG": fmt.Sprintf("t%d", i)}, rowMap{"NOTE": "x"}))
	}
	return events
}

// TestTxnRowsSubsetLookupCost guards that the lookups by subset do not scan
// every row of the table: 20,000 rows took about 17 s that way, and take
// milliseconds with the value index. The bound is far above the measured time
// so that a slow machine does not fail it, and far below the quadratic one.
func TestTxnRowsSubsetLookupCost(t *testing.T) {
	const (
		rowCount = 20000
		bound    = 5 * time.Second
	)
	for name, opts := range map[string]RowOptions{"key-only": {}, "all columns": allColumnsOpts} {
		t.Run(name, func(t *testing.T) {
			events := subsetShape(rowCount)
			start := time.Now()
			rows := ResolveRowsWith(nil, events, opts)
			assert.Less(t, time.Since(start), bound)

			seen := make(map[int]struct{}, len(events))
			for _, ev := range events {
				seen[rowOf(t, rows, ev)] = struct{}{}
			}
			require.Len(t, seen, len(events), "every UPDATE names a row of its own")
		})
	}
}

func BenchmarkTxnRowsSubsetLookups(b *testing.B) {
	for name, opts := range map[string]RowOptions{"key-only": {}, "all columns": allColumnsOpts} {
		b.Run(name, func(b *testing.B) {
			events := subsetShape(20000)
			b.ResetTimer()
			for b.Loop() {
				ResolveRowsWith(nil, events, opts)
			}
		})
	}
}

// inlineLOBShape is n INSERTs of ten columns, one of them an inline LOB value
// of lobSize bytes, followed by one UPDATE by key. The UPDATE makes ID the only
// DML column of the table, as under key-only logging.
func inlineLOBShape(n, lobSize int, asBytes bool) []*DMLEvent {
	text := strings.Repeat("x", lobSize)
	events := make([]*DMLEvent, 0, n+1)
	for i := range n {
		data := rowMap{"ID": fmt.Sprint(i)}
		for c := range 8 {
			data[fmt.Sprintf("C%d", c)] = fmt.Sprintf("v%d", c)
		}
		if asBytes {
			data["DOC"] = []byte(text)
		} else {
			data["DOC"] = text
		}
		events = append(events, rowInsert(data))
	}
	return append(events, rowUpdate(rowMap{"ID": "0"}, rowMap{"C0": "y"}))
}

// TestTxnRowsIndexesOnlyDMLColumns checks that the value index holds no entry
// for a column outside the table's DML columns, such as an inline LOB, as no
// lookup asks for it.
func TestTxnRowsIndexesOnlyDMLColumns(t *testing.T) {
	events := inlineLOBShape(10, 100, false)
	rows := ResolveRowsWith(nil, events, RowOptions{})
	vi := rows.values[tableRef{events[0].Schema, events[0].Table}]
	require.NotNil(t, vi)
	var cols []string
	for key := range vi.image {
		cols = append(cols, key.col)
	}
	assert.NotEmpty(t, cols)
	for _, col := range cols {
		assert.Equal(t, "ID", col, "only the DML columns are indexed")
	}
}

// BenchmarkTxnRowsInlineLOBs measures resolving INSERTs that carry an inline
// LOB value, which no lookup by subset asks for.
func BenchmarkTxnRowsInlineLOBs(b *testing.B) {
	const (
		rowCount = 5000
		lobSize  = 3900
	)
	for _, asBytes := range []bool{false, true} {
		for name, opts := range map[string]RowOptions{"key-only": {}, "all columns": allColumnsOpts} {
			kind := "string"
			if asBytes {
				kind = "bytes"
			}
			b.Run(kind+"/"+name, func(b *testing.B) {
				events := inlineLOBShape(rowCount, lobSize, asBytes)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					ResolveRowsWith(nil, events, opts)
				}
			})
		}
	}
}
