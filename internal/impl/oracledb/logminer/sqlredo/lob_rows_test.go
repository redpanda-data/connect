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
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type rowMap = map[string]any

func rowInsert(data rowMap) *DMLEvent {
	return &DMLEvent{Operation: OpInsert, Schema: "S", Table: "T", Data: data}
}

func rowUpdate(where, set rowMap) *DMLEvent {
	return &DMLEvent{Operation: OpUpdate, Schema: "S", Table: "T", OldValues: where, Data: set}
}

func rowDelete(where rowMap) *DMLEvent {
	return &DMLEvent{Operation: OpDelete, Schema: "S", Table: "T", OldValues: where}
}

// rowOf returns the row id of ev and fails when the resolver has none.
func rowOf(t *testing.T, rows *TxnRows, ev *DMLEvent) int {
	t.Helper()
	id, ok := rows.RowOfEvent(ev)
	require.True(t, ok, "event has no row")
	return id
}

// TestTxnRowsFollowsOneRow checks that an INSERT and the UPDATEs after it, each
// naming the row by the WHERE clause Oracle logs at that point, are one row.
func TestTxnRowsFollowsOneRow(t *testing.T) {
	tests := []struct {
		name   string
		insert rowMap
		// updates are the UPDATEs after the INSERT, as (WHERE, SET) pairs.
		updates [][2]rowMap
	}{
		{
			name:   "non-key column changes",
			insert: rowMap{"ID": "1", "TAG": "t"},
			updates: [][2]rowMap{
				{{"ID": "1", "TAG": "t"}, {"TAG": "t2"}},
				{{"ID": "1", "TAG": "t2"}, {"TAG": "t3"}},
			},
		},
		{
			// A NULL column is not in OldValues: the WHERE reads IS NULL.
			name:   "column goes from NULL to a value",
			insert: rowMap{"ID": "1", "TAG": "t", "N1": nil},
			updates: [][2]rowMap{
				{{"ID": "1", "TAG": "t"}, {"N1": "x"}},
				{{"ID": "1", "TAG": "t", "N1": "x"}, {"TAG": "t2"}},
				{{"ID": "1", "TAG": "t2", "N1": "x"}, {"TAG": "t3"}},
			},
		},
		{
			name:   "column goes from a value to NULL",
			insert: rowMap{"ID": "1", "TAG": "t", "N1": "x"},
			updates: [][2]rowMap{
				{{"ID": "1", "TAG": "t", "N1": "x"}, {"N1": nil}},
				{{"ID": "1", "TAG": "t"}, {"TAG": "t2"}},
				{{"ID": "1", "TAG": "t2"}, {"TAG": "t3"}},
			},
		},
		{
			name:   "primary key changes",
			insert: rowMap{"ID": "1", "TAG": "t"},
			updates: [][2]rowMap{
				{{"ID": "1", "TAG": "t"}, {"ID": "2"}},
				{{"ID": "2", "TAG": "t"}, {"TAG": "t2"}},
			},
		},
		{
			name:   "key columns change back",
			insert: rowMap{"ID": "1", "TAG": "t"},
			updates: [][2]rowMap{
				{{"ID": "1", "TAG": "t"}, {"TAG": "t2"}},
				{{"ID": "1", "TAG": "t2"}, {"TAG": "t"}},
				{{"ID": "1", "TAG": "t"}, {"TAG": "t4"}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			insert := rowInsert(test.insert)
			events := []*DMLEvent{insert}
			for _, upd := range test.updates {
				events = append(events, rowUpdate(upd[0], upd[1]))
			}
			rows := ResolveRows(nil, events)

			want := rowOf(t, rows, insert)
			for i, ev := range events[1:] {
				assert.Equal(t, want, rowOf(t, rows, ev), "update %d is another row than the INSERT", i)
			}
			assert.Same(t, insert, rows.InsertOf(want))
		})
	}
}

// TestTxnRowsKeepsRowsApart checks that different rows never share a row id and
// that a row deleted and inserted again is a new row.
func TestTxnRowsKeepsRowsApart(t *testing.T) {
	t.Run("rows with the same other columns", func(t *testing.T) {
		const n = 6
		var events []*DMLEvent
		for i := range n {
			id := fmt.Sprint(i)
			events = append(events,
				rowInsert(rowMap{"ID": id, "TAG": "t", "N1": nil}),
				rowUpdate(rowMap{"ID": id, "TAG": "t"}, rowMap{"TAG": "t2"}),
			)
		}
		rows := ResolveRows(nil, events)
		seen := map[int]int{}
		for i := range n {
			ins := rowOf(t, rows, events[2*i])
			assert.Equal(t, ins, rowOf(t, rows, events[2*i+1]), "row %d: the UPDATE must follow its INSERT", i)
			if other, dup := seen[ins]; dup {
				assert.Failf(t, "rows share an id", "rows %d and %d share row id %d", other, i, ins)
			}
			seen[ins] = i
		}
	})

	t.Run("rows differing only in a column that one WHERE omits", func(t *testing.T) {
		// A WHERE without N1 would match both rows, which were not alive together.
		first := rowInsert(rowMap{"ID": "1", "TAG": "t", "N1": "x"})
		del := rowDelete(rowMap{"ID": "1", "TAG": "t", "N1": "x"})
		second := rowInsert(rowMap{"ID": "1", "TAG": "t", "N1": nil})
		upd := rowUpdate(rowMap{"ID": "1", "TAG": "t"}, rowMap{"TAG": "t2"})
		rows := ResolveRows(nil, []*DMLEvent{first, del, second, upd})

		r1, _ := rows.RowOfEvent(first)
		rd, _ := rows.RowOfEvent(del)
		r2, _ := rows.RowOfEvent(second)
		ru, _ := rows.RowOfEvent(upd)
		assert.Equal(t, r1, rd)
		assert.NotEqual(t, r1, r2)
		assert.Equal(t, r2, ru)
	})

	t.Run("deleted and inserted again", func(t *testing.T) {
		first := rowInsert(rowMap{"ID": "1", "TAG": "t"})
		del := rowDelete(rowMap{"ID": "1", "TAG": "t"})
		second := rowInsert(rowMap{"ID": "1", "TAG": "t"})
		upd := rowUpdate(rowMap{"ID": "1", "TAG": "t"}, rowMap{"TAG": "t2"})
		rows := ResolveRows(nil, []*DMLEvent{first, del, second, upd})

		r1, r2 := rowOf(t, rows, first), rowOf(t, rows, second)
		assert.Equal(t, r1, rowOf(t, rows, del), "the DELETE removes the first row")
		assert.NotEqual(t, r1, r2, "the second INSERT is a new row")
		assert.Equal(t, r2, rowOf(t, rows, upd), "the UPDATE changes the new row")
		assert.Same(t, first, rows.InsertOf(r1))
		assert.Same(t, second, rows.InsertOf(r2))
	})
}

// TestTxnRowsUpdateWithoutKeys checks that an UPDATE with no WHERE values, such
// as the rollback of a LOB write, belongs to no row.
func TestTxnRowsUpdateWithoutKeys(t *testing.T) {
	ins := rowInsert(rowMap{"ID": "1"})
	for name, old := range map[string]rowMap{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			upd := rowUpdate(old, rowMap{"DOC": []byte{}})
			rows := ResolveRows(nil, []*DMLEvent{ins, upd})
			_, ok := rows.RowOfEvent(upd)
			assert.False(t, ok)
			_, ok = rows.RowOfEvent(ins)
			assert.True(t, ok)
		})
	}
	t.Run("nil resolver", func(t *testing.T) {
		var rows *TxnRows
		_, ok := rows.RowOfEvent(ins)
		assert.False(t, ok)
		assert.Nil(t, rows.InsertOf(0))
	})
}

// rowNullPattern is the set of N1..N4 that row i sets: bit k-1 of i is Nk.
func rowNullPattern(i int) rowMap {
	pattern := rowMap{}
	for k := 1; k <= 4; k++ {
		if i&(1<<(k-1)) != 0 {
			pattern[fmt.Sprintf("N%d", k)] = "x"
		}
	}
	return pattern
}

// rowsWithNullPatterns returns, for rows 1..n, the INSERT and the accumulator of
// its locator, keyed by ID, TAG and the N columns that are not NULL (a locator
// does not capture IS NULL).
func rowsWithNullPatterns(n int) ([]*DMLEvent, []*LobAccumulator) {
	var (
		events []*DMLEvent
		accs   []*LobAccumulator
	)
	for i := 1; i <= n; i++ {
		id := fmt.Sprint(i)
		data := rowMap{"ID": id, "TAG": "t", "DOC": []byte{}}
		pk := rowMap{"ID": id, "TAG": "t"}
		for k := 1; k <= 4; k++ {
			col := fmt.Sprintf("N%d", k)
			data[col] = nil
		}
		for col, val := range rowNullPattern(i) {
			data[col], pk[col] = val, val
		}
		events = append(events, rowInsert(data))
		acc := newLobAcc(false, id, fmt.Sprintf("0x000003.%08x.0010", 0x11000+i), lobFrag(1, "value-"+id))
		acc.PKValues = pk
		accs = append(accs, acc)
	}
	return events, accs
}

// TestTxnRowsManyNullPatterns checks that, with many rows whose accumulators
// each have a different set of key columns, every accumulator merges into its
// own row's INSERT and none is left over.
func TestTxnRowsManyNullPatterns(t *testing.T) {
	const n = 12
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			events, accs := rowsWithNullPatterns(n)
			state := stateOf(accs...)
			if coalesce {
				CoalesceRekeyedLOBs(state, events)
			}
			unmerged := MergeLOBsIntoDMLEvents(state, events, nil)
			assert.Empty(t, unmerged, "every accumulator has an INSERT")
			for i, ev := range events {
				assert.Equal(t, fmt.Sprintf("value-%d", i+1), ev.Data["DOC"], "row %d", i+1)
			}
		})
	}

	t.Run("rows are distinct", func(t *testing.T) {
		events, accs := rowsWithNullPatterns(n)
		rows := ResolveRows(stateOf(accs...), events)
		seen := map[int]int{}
		for i, ev := range events {
			row := rowOf(t, rows, ev)
			if other, dup := seen[row]; dup {
				assert.Failf(t, "rows share an id", "rows %d and %d share row id %d", other+1, i+1, row)
			}
			seen[row] = i
		}
	})

	t.Run("with a tag update and the locator of the new tag", func(t *testing.T) {
		events, accs := rowsWithNullPatterns(n)
		var all []*DMLEvent
		all = append(all, events...)
		for i, acc := range accs {
			id := fmt.Sprint(i + 1)
			old := rowMap{"ID": id, "TAG": "t"}
			maps.Copy(old, rowNullPattern(i+1))
			all = append(all, rowUpdate(old, rowMap{"TAG": "t2"}))
			// The locator after the UPDATE names the new TAG.
			acc.PKValues = rowMap{"ID": id, "TAG": "t2"}
			maps.Copy(acc.PKValues, rowNullPattern(i+1))
		}
		state := stateOf(accs...)
		CoalesceRekeyedLOBs(state, all)
		unmerged := MergeLOBsIntoDMLEvents(state, all, nil)
		assert.Empty(t, unmerged)
		for i, ev := range events {
			assert.Equal(t, fmt.Sprintf("value-%d", i+1), ev.Data["DOC"], "row %d", i+1)
		}
	})
}

// TestTxnRowsMergeByValue checks that an accumulator that the resolver cannot
// place still merges into the INSERT whose data holds its key values.
func TestTxnRowsMergeByValue(t *testing.T) {
	t.Run("key column that no WHERE clause names", func(t *testing.T) {
		other := rowInsert(rowMap{"ID": "2", "GHOST": "other", "DOC": nil})
		insert := rowInsert(rowMap{"ID": "1", "GHOST": "g", "DOC": nil})
		acc := newLobAcc(false, "1", lobRSEarly, lobFrag(1, "by-value"))
		acc.PKValues = rowMap{"ID": "1", "GHOST": "g"}

		unmerged := MergeLOBsIntoDMLEvents(stateOf(acc), []*DMLEvent{other, insert}, nil)
		assert.Empty(t, unmerged)
		assert.Equal(t, "by-value", insert.Data["DOC"])
		assert.Nil(t, other.Data["DOC"], "another row must be left alone")
	})

	t.Run("key values of another type", func(t *testing.T) {
		// The INSERT holds the number 1, the locator the text "1".
		insert := rowInsert(rowMap{"ID": int64(1), "DOC": nil})
		other := rowInsert(rowMap{"ID": int64(2), "DOC": nil})
		acc := newLobAcc(false, "1", lobRSEarly, lobFrag(1, "typed"))

		unmerged := MergeLOBsIntoDMLEvents(stateOf(acc), []*DMLEvent{other, insert}, nil)
		assert.Empty(t, unmerged)
		assert.Equal(t, "typed", insert.Data["DOC"])
		assert.Nil(t, other.Data["DOC"])
	})

	t.Run("no INSERT holds the key values", func(t *testing.T) {
		insert := rowInsert(rowMap{"ID": "1", "DOC": nil})
		acc := newLobAcc(false, "1", lobRSEarly, lobFrag(1, "x"))
		acc.PKValues = rowMap{"ID": "1", "GHOST": "g"}

		unmerged := MergeLOBsIntoDMLEvents(stateOf(acc), []*DMLEvent{insert}, nil)
		assert.Len(t, unmerged, 1, "the value is delivered on its own")
		assert.Nil(t, insert.Data["DOC"])
	})
}

// TestTxnRowsMergeFinalInlineByRow checks that an inline LOB-only UPDATE keyed
// by an intermediate identity of the row is merged into the row's INSERT.
func TestTxnRowsMergeFinalInlineByRow(t *testing.T) {
	t.Run("intermediate identity", func(t *testing.T) {
		insert := rowInsert(rowMap{"ID": "1", "TAG": "t", "N1": nil, "DOC": []byte{}})
		other := rowInsert(rowMap{"ID": "2", "TAG": "t", "N1": nil, "DOC": []byte{}})
		tagA := rowUpdate(rowMap{"ID": "1", "TAG": "t"}, rowMap{"TAG": "a"})
		inline := rowUpdate(rowMap{"ID": "1", "TAG": "a"}, rowMap{"DOC": "inline"})
		tagT := rowUpdate(rowMap{"ID": "1", "TAG": "a"}, rowMap{"TAG": "t"})
		events := []*DMLEvent{insert, other, tagA, inline, tagT}

		rows := ResolveRows(nil, events)
		merged, known := MergeFinalInlineLOBValuesByRow(rows, inline, rowMap{"DOC": "inline"}, nil)
		assert.True(t, merged)
		assert.True(t, known)
		assert.Equal(t, "inline", insert.Data["DOC"])
		assert.Equal(t, []byte{}, other.Data["DOC"], "another row must be left alone")
	})

	t.Run("an empty LOB placeholder needs key values", func(t *testing.T) {
		insert := rowInsert(rowMap{"ID": "1", "DOC": "value"})
		withKeys := rowUpdate(rowMap{"ID": "1"}, rowMap{"DOC": []byte{}})
		rows := ResolveRows(nil, []*DMLEvent{insert, withKeys})
		merged, _ := MergeFinalInlineLOBValuesByRow(rows, withKeys, rowMap{"DOC": []byte{}}, nil)
		assert.True(t, merged)
		assert.Equal(t, []byte{}, insert.Data["DOC"])
	})

	t.Run("row without an INSERT", func(t *testing.T) {
		insert := rowInsert(rowMap{"ID": "1", "DOC": []byte{}})
		committed := rowUpdate(rowMap{"ID": "2", "TAG": "t"}, rowMap{"DOC": "inline"})
		committedTag := rowUpdate(rowMap{"ID": "2", "TAG": "t"}, rowMap{"TAG": "a"})
		rows := ResolveRows(nil, []*DMLEvent{insert, committed, committedTag})
		merged, known := MergeFinalInlineLOBValuesByRow(rows, committed, rowMap{"DOC": "inline"}, nil)
		assert.False(t, merged)
		assert.True(t, known, "a known row without an INSERT is final: no fallback by value")
		assert.Equal(t, []byte{}, insert.Data["DOC"], "the INSERT of another row must be left alone")
	})

	t.Run("event the resolver does not know", func(t *testing.T) {
		insert := rowInsert(rowMap{"ID": "1", "DOC": []byte{}})
		keyless := rowUpdate(nil, rowMap{"DOC": "inline"})
		rows := ResolveRows(nil, []*DMLEvent{insert, keyless})
		merged, known := MergeFinalInlineLOBValuesByRow(rows, keyless, rowMap{"DOC": "inline"}, nil)
		assert.False(t, merged)
		assert.False(t, known)
		merged, known = MergeFinalInlineLOBValuesByRow(nil, keyless, rowMap{"DOC": "inline"}, nil)
		assert.False(t, merged)
		assert.False(t, known)
		assert.Equal(t, []byte{}, insert.Data["DOC"])
	})
}

const takeoverRSID = "0x000003.00011d09.0001"

// atSSN gives ev a redo position and returns it.
func atSSN(ev *DMLEvent, ssn int64) *DMLEvent {
	ev.RSID, ev.SSN = takeoverRSID, ssn
	return ev
}

// writeAt returns a locator accumulator for ID=1 with one write per position.
func writeAt(frags ...struct {
	ssn  int64
	data string
},
) *LobAccumulator {
	acc := &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", PKValues: rowMap{"ID": "1"}}
	for _, f := range frags {
		acc.AddFragmentAt(1, []byte(f.data), takeoverRSID, f.ssn)
		acc.SetLastWrite(takeoverRSID, f.ssn)
	}
	return acc
}

type posWrite = struct {
	ssn  int64
	data string
}

// TestTakeoverSplitsAccumulator checks that the writes of a row that gave up a
// locator key and those of the row inserted under it stay apart.
func TestTakeoverSplitsAccumulator(t *testing.T) {
	const (
		valueA = "AAAAAAAAAAAAAAAA"
		valueB = "bb"
	)

	t.Run("key updated away then inserted", func(t *testing.T) {
		insertA := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 1)
		updA := atSSN(rowUpdate(rowMap{"ID": "1"}, rowMap{"ID": "2"}), 3)
		insertB := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 5)
		events := []*DMLEvent{insertA, updA, insertB}
		state := stateOf(writeAt(posWrite{2, valueA}, posWrite{6, valueB}))

		CoalesceRekeyedLOBs(state, events)
		assert.Len(t, state.Accumulators, 2)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, valueA, insertA.Data["DOC"])
		assert.Equal(t, valueB, insertB.Data["DOC"])
	})

	t.Run("committed row rewritten then key taken", func(t *testing.T) {
		updA := atSSN(rowUpdate(rowMap{"ID": "1"}, rowMap{"ID": "2"}), 3)
		insertB := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 5)
		events := []*DMLEvent{updA, insertB}
		state := stateOf(writeAt(posWrite{2, valueA}, posWrite{6, valueB}))

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, valueA, updA.Data["DOC"], "the value of the first row goes to its UPDATE")
		assert.Equal(t, valueB, insertB.Data["DOC"])
	})

	t.Run("deleted then inserted again", func(t *testing.T) {
		insertA := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 1)
		delA := atSSN(rowDelete(rowMap{"ID": "1"}), 3)
		insertB := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 5)
		events := []*DMLEvent{insertA, delA, insertB}
		state := stateOf(writeAt(posWrite{2, valueA}, posWrite{6, valueB}))

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, valueB, insertB.Data["DOC"], "the new row must not inherit the old value")
	})

	t.Run("key taken twice", func(t *testing.T) {
		insertA := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 1)
		delA := atSSN(rowDelete(rowMap{"ID": "1"}), 3)
		insertB := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 5)
		delB := atSSN(rowDelete(rowMap{"ID": "1"}), 7)
		insertC := atSSN(rowInsert(rowMap{"ID": "1", "DOC": []byte{}}), 9)
		events := []*DMLEvent{insertA, delA, insertB, delB, insertC}
		state := stateOf(writeAt(posWrite{2, valueA}, posWrite{6, valueB}, posWrite{10, "c"}))

		CoalesceRekeyedLOBs(state, events)
		assert.Len(t, state.Accumulators, 3)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, valueA, insertA.Data["DOC"])
		assert.Equal(t, valueB, insertB.Data["DOC"])
		assert.Equal(t, "c", insertC.Data["DOC"])
	})

	t.Run("no positions known", func(t *testing.T) {
		insertA := rowInsert(rowMap{"ID": "1", "DOC": []byte{}})
		updA := rowUpdate(rowMap{"ID": "1"}, rowMap{"ID": "2"})
		insertB := rowInsert(rowMap{"ID": "1", "DOC": []byte{}})
		events := []*DMLEvent{insertA, updA, insertB}
		acc := newLobAcc(false, "1", "", lobFrag(1, valueA))
		state := stateOf(acc)

		CoalesceRekeyedLOBs(state, events)
		require.Len(t, state.Accumulators, 1, "nothing may be split")
		assert.Same(t, acc, state.Accumulators[LobKey{Schema: "S", Table: "T", Column: "DOC", PKString: FormatPKString(acc.PKValues)}])
		assert.Equal(t, valueA, string(acc.Fragments[0].Data))
		assert.NotPanics(t, func() { MergeLOBsIntoDMLEvents(state, events, nil) })
		assert.Equal(t, valueA, insertB.Data["DOC"], "the latest holder of the key keeps the writes")
		assert.Equal(t, []byte{}, insertA.Data["DOC"], "the other row is not matched by value")
	})
}

// locAcc returns an accumulator of S.T.DOC located by the given columns.
func locAcc(loc rowMap) *LobAccumulator {
	return &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", PKValues: loc}
}

// write adds a write of data at offset, made at redo position ssn.
func (a *LobAccumulator) write(ssn, offset int64, data string) *LobAccumulator {
	a.AddFragmentAt(offset, []byte(data), takeoverRSID, ssn)
	a.SetLastWrite(takeoverRSID, ssn)
	return a
}

// trim adds a LOB_TRIM to n at redo position ssn.
func (a *LobAccumulator) trim(ssn, n int64) *LobAccumulator {
	a.TrimToAt(n, takeoverRSID, ssn)
	a.SetLastWrite(takeoverRSID, ssn)
	return a
}

// TestTakeoverByUpdate checks that the writes of rows stay apart when a key
// update moves a row onto a locator key another row left.
func TestTakeoverByUpdate(t *testing.T) {
	const (
		valueA = "AAAAAAAAAAAAAAAA"
		valueB = "BBBBBBBBBBBBBBBB"
	)
	insert := func(id string, ssn int64) *DMLEvent {
		return atSSN(rowInsert(rowMap{"ID": id, "DOC": []byte{}}), ssn)
	}
	rekey := func(from, to string, ssn int64) *DMLEvent {
		return atSSN(rowUpdate(rowMap{"ID": from}, rowMap{"ID": to}), ssn)
	}

	t.Run("another row updated onto the vacated key", func(t *testing.T) {
		insertA, insertB := insert("1", 1), insert("2", 2)
		events := []*DMLEvent{insertA, insertB, rekey("1", "3", 5), rekey("2", "1", 6)}
		state := stateOf(
			locAcc(rowMap{"ID": "1"}).write(3, 1, valueA).trim(8, 4),
			locAcc(rowMap{"ID": "2"}).write(4, 1, valueB),
			locAcc(rowMap{"ID": "3"}).trim(7, 4),
		)

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, "AAAA", insertA.Data["DOC"])
		assert.Equal(t, "BBBB", insertB.Data["DOC"])
	})

	t.Run("primary keys swapped through a temporary id", func(t *testing.T) {
		insertA, insertB := insert("1", 1), insert("2", 2)
		events := []*DMLEvent{insertA, insertB, rekey("1", "99", 5), rekey("2", "1", 6), rekey("99", "2", 7)}
		state := stateOf(
			locAcc(rowMap{"ID": "1"}).write(3, 1, valueA).trim(9, 5),
			locAcc(rowMap{"ID": "2"}).write(4, 1, valueB).trim(8, 5),
		)

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, "AAAAA", insertA.Data["DOC"])
		assert.Equal(t, "BBBBB", insertB.Data["DOC"])
	})

	t.Run("trims of different lengths on rows sharing a key", func(t *testing.T) {
		const (
			trimA = 300
			trimB = 200
		)
		var (
			longA = strings.Repeat("a", 2000)
			longB = strings.Repeat("b", 1500)
		)
		for name, order := range map[string][2]int64{"A trimmed first": {7, 8}, "B trimmed first": {8, 7}} {
			t.Run(name, func(t *testing.T) {
				insertA, insertB := insert("1", 1), insert("2", 2)
				events := []*DMLEvent{insertA, insertB, rekey("1", "3", 5), rekey("2", "1", 6)}
				state := stateOf(
					locAcc(rowMap{"ID": "1"}).write(3, 1, longA).trim(order[1], trimB),
					locAcc(rowMap{"ID": "2"}).write(4, 1, longB),
					locAcc(rowMap{"ID": "3"}).trim(order[0], trimA),
				)

				CoalesceRekeyedLOBs(state, events)
				assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
				assert.Equal(t, longA[:trimA], insertA.Data["DOC"])
				assert.Equal(t, longB[:trimB], insertB.Data["DOC"])
			})
		}
	})

	t.Run("trims of different lengths after a key swap", func(t *testing.T) {
		var (
			longA = strings.Repeat("a", 2000)
			longB = strings.Repeat("b", 1500)
		)
		insertA, insertB := insert("1", 1), insert("2", 2)
		events := []*DMLEvent{insertA, insertB, rekey("1", "99", 5), rekey("2", "1", 6), rekey("99", "2", 7)}
		state := stateOf(
			locAcc(rowMap{"ID": "1"}).write(3, 1, longA).trim(9, 200),
			locAcc(rowMap{"ID": "2"}).write(4, 1, longB).trim(8, 300),
		)

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, longA[:300], insertA.Data["DOC"])
		assert.Equal(t, longB[:200], insertB.Data["DOC"])
	})

	t.Run("write after a trim on a shared key", func(t *testing.T) {
		var (
			longA = strings.Repeat("a", 2000)
			longB = strings.Repeat("b", 1500)
		)
		insertA, insertB := insert("1", 1), insert("2", 2)
		events := []*DMLEvent{insertA, insertB, rekey("1", "3", 5), rekey("2", "1", 6)}
		state := stateOf(
			locAcc(rowMap{"ID": "1"}).write(3, 1, longA).trim(8, 200).write(9, 201, "TAIL"),
			locAcc(rowMap{"ID": "2"}).write(4, 1, longB),
			locAcc(rowMap{"ID": "3"}).trim(7, 300),
		)

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, longA[:300], insertA.Data["DOC"])
		assert.Equal(t, longB[:200]+"TAIL", insertB.Data["DOC"])
	})

	t.Run("positions unknown", func(t *testing.T) {
		var (
			longA = strings.Repeat("a", 2000)
			longB = strings.Repeat("b", 1500)
		)
		insertA, insertB := insert("1", 1), insert("2", 2)
		events := []*DMLEvent{insertA, insertB, rekey("1", "3", 5), rekey("2", "1", 6)}
		unknown := locAcc(rowMap{"ID": "1"}).write(3, 1, longA)
		unknown.AddFragment(1, []byte("zz"))
		unknown.TrimToAt(200, "", 0)
		state := stateOf(
			unknown,
			locAcc(rowMap{"ID": "2"}).write(4, 1, longB),
		)

		assert.False(t, unknown.replayable())
		assert.NotPanics(t, func() {
			CoalesceRekeyedLOBs(state, events)
			MergeLOBsIntoDMLEvents(state, events, nil)
		})
		for _, acc := range state.Accumulators {
			assert.Empty(t, acc.raw)
			assert.False(t, acc.rawKept)
		}
	})

	t.Run("original row returns to its key", func(t *testing.T) {
		const trimmed = 100
		var (
			longA   = strings.Repeat("a", 200)
			shortB  = strings.Repeat("b", 90)
			insertA = insert("1", 1)
			insertB = insert("1", 4)
			events  = []*DMLEvent{insertA, rekey("1", "3", 3), insertB, atSSN(rowDelete(rowMap{"ID": "1"}), 6), rekey("3", "1", 7)}
			state   = stateOf(
				locAcc(rowMap{"ID": "1"}).write(2, 1, longA).write(5, 1, shortB).trim(8, trimmed),
			)
		)

		CoalesceRekeyedLOBs(state, events)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, strings.Repeat("a", trimmed), insertA.Data["DOC"])
		assert.Equal(t, shortB, insertB.Data["DOC"])
	})

	t.Run("locator column going away and back", func(t *testing.T) {
		loc := func(tag string) rowMap { return rowMap{"ID": "1", "TAG": tag} }
		var (
			insertRow = atSSN(rowInsert(rowMap{"ID": "1", "TAG": "a", "DOC": []byte{}}), 1)
			events    = []*DMLEvent{
				insertRow,
				atSSN(rowUpdate(loc("a"), rowMap{"TAG": "b"}), 3),
				atSSN(rowUpdate(loc("b"), rowMap{"TAG": "a"}), 5),
			}
			state = stateOf(
				locAcc(loc("a")).write(2, 1, "aaaa").write(6, 9, "cccc"),
				locAcc(loc("b")).write(4, 5, "bbbb"),
			)
		)

		rows := buildTxnRows(state, events)
		assert.Empty(t, rows.takeovers, "one row must not take a key over from itself")
		assert.Empty(t, rows.apartRows)
		CoalesceRekeyedLOBs(state, events)
		assert.Len(t, state.Accumulators, 1)
		assert.Empty(t, MergeLOBsIntoDMLEvents(state, events, nil))
		assert.Equal(t, "aaaabbbbcccc", insertRow.Data["DOC"])
	})

	t.Run("one row seen as two by the resolver", func(t *testing.T) {
		// The second UPDATE names a TAG the row never had in the resolver's
		// view, so it gets a row of its own at the locator of the first.
		var (
			insertRow = insert("1", 1)
			events    = []*DMLEvent{
				insertRow,
				rekey("1", "2", 3),
				atSSN(rowUpdate(rowMap{"ID": "2", "TAG": "x"}, rowMap{"ID": "1"}), 5),
			}
			state = stateOf(
				locAcc(rowMap{"ID": "1"}).write(2, 1, "aaaa").write(6, 9, "cccc"),
				locAcc(rowMap{"ID": "2"}).write(4, 5, "bbbb"),
			)
		)

		rows := buildTxnRows(state, events)
		assert.Empty(t, rows.takeovers)
		assert.Empty(t, rows.apartRows)
		CoalesceRekeyedLOBs(state, events)
		assert.Len(t, state.Accumulators, 1)
	})
}

// TestRawFragmentsDoNotChangeAssembly checks that an accumulator which is
// never split assembles from Fragments alone, whether or not raw is held.
func TestRawFragmentsDoNotChangeAssembly(t *testing.T) {
	acc := locAcc(rowMap{"ID": "1"}).
		write(1, 1, strings.Repeat("a", 50)).trim(2, 20).write(3, 21, "tail").trim(4, 22)
	require.True(t, acc.rawKept)
	assert.Len(t, acc.raw, 2)
	want := strings.Repeat("a", 20) + "ta"
	assert.Equal(t, want, acc.Assemble())

	state := stateOf(acc)
	CoalesceRekeyedLOBs(state, nil)
	assert.Nil(t, acc.raw)
	assert.False(t, acc.rawKept)
	assert.Equal(t, want, acc.Assemble())

	untrimmed := locAcc(rowMap{"ID": "1"}).write(1, 1, "abc")
	assert.False(t, untrimmed.rawKept, "an untrimmed accumulator keeps no raw")
}
