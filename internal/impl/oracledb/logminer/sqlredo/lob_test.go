// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeInlineLOBValues(t *testing.T) {
	tests := []struct {
		name              string
		lobData           map[string]any
		schema            string
		table             string
		pkValues          map[string]any
		events            []*DMLEvent
		expectedDataPerEv []map[string]any
		expectedMerged    bool
	}{
		{
			name:   "nil pkValues merges into all inserts for schema.table",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "hello"},
			pkValues: nil,
			events: []*DMLEvent{
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "2", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": "hello"},
				{"ID": "2", "RESUME": "hello"},
			},
			expectedMerged: true,
		},
		{
			name:   "pkValues matches first row only first insert updated",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "row1 content"},
			pkValues: map[string]any{"ID": "1"},
			events: []*DMLEvent{
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "2", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": "row1 content"},
				{"ID": "2", "RESUME": nil},
			},
			expectedMerged: true,
		},
		{
			name:   "pkValues matches second row only second insert updated",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "row2 content"},
			pkValues: map[string]any{"ID": "2"},
			events: []*DMLEvent{
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "2", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": nil},
				{"ID": "2", "RESUME": "row2 content"},
			},
			expectedMerged: true,
		},
		{
			name:   "empty byte slice is EMPTY_CLOB placeholder and is skipped",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": []byte{}},
			pkValues: nil,
			events: []*DMLEvent{
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": "assembled data"}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": "assembled data"},
			},
			expectedMerged: true,
		},
		{
			name:   "different schema is not modified",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "should not apply"},
			pkValues: nil,
			events: []*DMLEvent{
				{Schema: "OTHER", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": nil},
			},
			expectedMerged: false,
		},
		{
			name:   "different table is not modified",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "should not apply"},
			pkValues: nil,
			events: []*DMLEvent{
				{Schema: "HR", Table: "OTHER_TABLE", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": nil},
			},
			expectedMerged: false,
		},
		{
			name:   "pkValues with no matching INSERT reports unmerged",
			schema: "HR", table: "EMPLOYEES",
			lobData:  map[string]any{"RESUME": "orphaned content"},
			pkValues: map[string]any{"ID": "999"},
			events: []*DMLEvent{
				{Schema: "HR", Table: "EMPLOYEES", Operation: OpInsert, Data: map[string]any{"ID": "1", "RESUME": nil}},
			},
			expectedDataPerEv: []map[string]any{
				{"ID": "1", "RESUME": nil},
			},
			expectedMerged: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			merged := MergeInlineLOBValues(tt.lobData, tt.schema, tt.table, tt.pkValues, tt.events, nil)
			assert.Equal(t, tt.expectedMerged, merged)
			for i, ev := range tt.events {
				assert.Equal(t, tt.expectedDataPerEv[i], ev.Data, "event[%d]", i)
			}
		})
	}
}

func TestAssembleOffsetValidation(t *testing.T) {
	t.Run("valid 1-based offsets assemble correctly", func(t *testing.T) {
		acc := &LobAccumulator{IsBinary: true}
		acc.AddFragment(1, []byte{0x41, 0x42})
		acc.AddFragment(3, []byte{0x43})
		assert.Equal(t, []byte{0x41, 0x42, 0x43}, acc.Assemble())
	})

	t.Run("offset < 1 is skipped, does not panic", func(t *testing.T) {
		acc := &LobAccumulator{IsBinary: true}
		acc.AddFragment(0, []byte{0x41, 0x42}) // invalid: Oracle offsets are 1-based
		acc.AddFragment(1, []byte{0x58})
		assert.NotPanics(t, func() {
			assert.Equal(t, []byte{0x58}, acc.Assemble())
		})
	})

	t.Run("overflowing offset is skipped, does not panic", func(t *testing.T) {
		acc := &LobAccumulator{IsBinary: true}
		acc.AddFragment(math.MaxInt64, []byte{0x41, 0x42}) // corrupt: (offset-1)+len overflows int64
		acc.AddFragment(1, []byte{0x58})
		assert.NotPanics(t, func() {
			assert.Equal(t, []byte{0x58}, acc.Assemble())
		})
	})

	t.Run("CLOB gaps are space-filled", func(t *testing.T) {
		acc := &LobAccumulator{IsBinary: false}
		acc.AddFragment(1, []byte("ab"))
		acc.AddFragment(5, []byte("z"))
		assert.Equal(t, "ab  z", acc.Assemble())
	})
}

// Oracle declares CLOB/NCLOB offsets in characters, not UTF-8 bytes.
func TestAssembleCharacterOffsets(t *testing.T) {
	t.Run("multibyte chunks are placed by character offset", func(t *testing.T) {
		acc := &LobAccumulator{}
		acc.AddFragment(1, []byte("é😀"))
		acc.AddFragment(3, []byte("日本"))
		assert.Equal(t, "é😀日本", acc.Assemble())
	})

	t.Run("out-of-order multibyte chunks", func(t *testing.T) {
		acc := &LobAccumulator{}
		acc.AddFragment(3, []byte("日本"))
		acc.AddFragment(1, []byte("é😀"))
		assert.Equal(t, "é😀日本", acc.Assemble())
	})

	t.Run("gaps after multibyte data are space-filled by character", func(t *testing.T) {
		acc := &LobAccumulator{}
		acc.AddFragment(1, []byte("😀"))
		acc.AddFragment(4, []byte("é"))
		assert.Equal(t, "😀  é", acc.Assemble())
	})

	t.Run("later overlapping fragment wins, by character", func(t *testing.T) {
		acc := &LobAccumulator{}
		acc.AddFragment(1, []byte("😀😀😀😀"))
		acc.AddFragment(2, []byte("éé"))
		assert.Equal(t, "😀éé😀", acc.Assemble())
	})

	t.Run("invalid UTF-8 bytes in non-overlapping chunks are preserved", func(t *testing.T) {
		acc := &LobAccumulator{}
		acc.AddFragment(1, []byte{'a', 0xff})
		acc.AddFragment(3, []byte("b"))
		assert.Equal(t, "a\xffb", acc.Assemble())
	})
}

func TestPkMatches(t *testing.T) {
	t.Run("empty pkValues does not vacuously match", func(t *testing.T) {
		assert.False(t, pkMatches(map[string]any{"ID": "1", "VAL": "x"}, map[string]any{}))
	})
	t.Run("subset match", func(t *testing.T) {
		assert.True(t, pkMatches(map[string]any{"ID": "1", "VAL": "x"}, map[string]any{"ID": "1"}))
	})
	t.Run("value mismatch", func(t *testing.T) {
		assert.False(t, pkMatches(map[string]any{"ID": "2"}, map[string]any{"ID": "1"}))
	})
	t.Run("missing key", func(t *testing.T) {
		assert.False(t, pkMatches(map[string]any{"OTHER": "1"}, map[string]any{"ID": "1"}))
	})
}

// TestMergeLOBsEmptyPKNoMisroute verifies that a ROWID-only SELECT_LOB_LOCATOR
// (which yields an empty PK set) does NOT get merged into an arbitrary INSERT.
// Previously the empty PK matched the first event vacuously; now, with two
// candidate rows for the table, the accumulator is left unmerged (Pass 3 cannot
// disambiguate) so the caller synthesizes a separate event instead of corrupting
// the wrong row.
func TestMergeLOBsEmptyPKNoMisroute(t *testing.T) {
	state := NewTxnLOBState()
	key := LobKey{Schema: "S", Table: "T", Column: "DOC"}
	acc := &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", IsBinary: false, PKValues: map[string]any{}}
	acc.AddFragment(1, []byte("hello"))
	state.Accumulators[key] = acc

	events := []*DMLEvent{
		{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "1"}},
		{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "2"}},
	}

	unmerged := MergeLOBsIntoDMLEvents(state, events, nil)

	// Neither INSERT should have had the LOB written into it.
	for _, ev := range events {
		_, has := ev.Data["DOC"]
		assert.Falsef(t, has, "LOB must not be misrouted into row ID=%v", ev.Data["ID"])
	}
	// The accumulator is returned as unmerged for the caller to synthesize.
	require.Len(t, unmerged, 1)
	assert.Equal(t, "DOC", unmerged[0].Column)
}

// TestMergeLOBsEmptyPKSingleCandidate confirms the Pass-3 single-candidate path
// still merges correctly when there is exactly one row for the table.
func TestMergeLOBsEmptyPKSingleCandidate(t *testing.T) {
	state := NewTxnLOBState()
	key := LobKey{Schema: "S", Table: "T", Column: "DOC"}
	acc := &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", IsBinary: false, PKValues: map[string]any{}}
	acc.AddFragment(1, []byte("hello"))
	state.Accumulators[key] = acc

	events := []*DMLEvent{
		{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "1"}},
	}

	unmerged := MergeLOBsIntoDMLEvents(state, events, nil)
	assert.Empty(t, unmerged)
	assert.Equal(t, "hello", events[0].Data["DOC"])
}

// TestMergeLOBsSkipsDeleteEvents checks that LOBs are never written into DELETE
// events, which have nil Data.
func TestMergeLOBsSkipsDeleteEvents(t *testing.T) {
	newDelete := func(id string) *DMLEvent {
		return &DMLEvent{Operation: OpDelete, Schema: "S", Table: "T", OldValues: map[string]any{"ID": id}}
	}
	newUpdate := func(id string) *DMLEvent {
		return &DMLEvent{Operation: OpUpdate, Schema: "S", Table: "T", Data: map[string]any{"NAME": "x"}, OldValues: map[string]any{"ID": id}}
	}
	// newRename changes NAME from "row2" to "changed" on row 2.
	newRename := func() *DMLEvent {
		return &DMLEvent{Operation: OpUpdate, Schema: "S", Table: "T", Data: map[string]any{"NAME": "changed"}, OldValues: map[string]any{"ID": "2", "NAME": "row2"}}
	}

	tests := []struct {
		name         string
		pk           map[string]any
		events       []*DMLEvent
		wantUnmerged int
		// wantMergedIdx is the event expected to get the LOB, or -1 for none.
		wantMergedIdx int
	}{
		{
			name:          "pass 2: only PK match is a DELETE drops accumulator",
			pk:            map[string]any{"ID": "1"},
			events:        []*DMLEvent{newDelete("1")},
			wantUnmerged:  0,
			wantMergedIdx: -1,
		},
		{
			name:          "pass 2: merges into earlier UPDATE, skipping later DELETE",
			pk:            map[string]any{"ID": "1"},
			events:        []*DMLEvent{newUpdate("1"), newDelete("1")},
			wantUnmerged:  0,
			wantMergedIdx: 0,
		},
		{
			name: "pass 2: merges into earlier INSERT, skipping later DELETE",
			pk:   map[string]any{"ID": "1"},
			events: []*DMLEvent{
				{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "1"}},
				newDelete("1"),
			},
			wantUnmerged:  0,
			wantMergedIdx: 0,
		},
		{
			name:          "pass 2: DELETE of a different row does not drop accumulator",
			pk:            map[string]any{"ID": "1"},
			events:        []*DMLEvent{newDelete("2")},
			wantUnmerged:  1,
			wantMergedIdx: -1,
		},
		{
			name:          "pass 2: UPDATE of the row next to a DELETE of another row merges into the UPDATE",
			pk:            map[string]any{"ID": "1"},
			events:        []*DMLEvent{newUpdate("1"), newDelete("2")},
			wantUnmerged:  0,
			wantMergedIdx: 0,
		},
		{
			// PKValues reflect the row after earlier updates, so match the UPDATE post-image.
			name: "pass 2: post-image PK matches UPDATE ahead of a later DELETE",
			pk:   map[string]any{"ID": "2", "NAME": "changed"},
			events: []*DMLEvent{
				newRename(),
				{Operation: OpDelete, Schema: "S", Table: "T", OldValues: map[string]any{"ID": "2", "NAME": "changed"}},
			},
			wantUnmerged:  0,
			wantMergedIdx: 0,
		},
		{
			name:          "pass 2: post-image PK matches UPDATE with no DELETE",
			pk:            map[string]any{"ID": "2", "NAME": "changed"},
			events:        []*DMLEvent{newRename()},
			wantUnmerged:  0,
			wantMergedIdx: 0,
		},
		{
			// A second candidate keeps Pass 3's single-candidate fallback from merging.
			name:          "pass 2: PK differing from UPDATE post-image is unmerged",
			pk:            map[string]any{"ID": "2", "NAME": "other"},
			events:        []*DMLEvent{newRename(), newUpdate("3")},
			wantUnmerged:  1,
			wantMergedIdx: -1,
		},
		{
			// The DELETE row may own the LOB, so merging into the UPDATE is unsafe.
			name:          "pass 3: empty PK with UPDATE and DELETE is ambiguous and returned unmerged",
			pk:            map[string]any{},
			events:        []*DMLEvent{newUpdate("1"), newDelete("2")},
			wantUnmerged:  1,
			wantMergedIdx: -1,
		},
		{
			name:          "pass 3: empty PK with only a DELETE drops accumulator",
			pk:            map[string]any{},
			events:        []*DMLEvent{newDelete("1")},
			wantUnmerged:  0,
			wantMergedIdx: -1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := NewTxnLOBState()
			key := LobKey{Schema: "S", Table: "T", Column: "DOC"}
			acc := &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", PKValues: test.pk}
			acc.AddFragment(1, []byte("hello"))
			state.Accumulators[key] = acc

			var unmerged []*LobAccumulator
			require.NotPanics(t, func() {
				unmerged = MergeLOBsIntoDMLEvents(state, test.events, nil)
			})
			assert.Len(t, unmerged, test.wantUnmerged)

			for i, ev := range test.events {
				if ev.Operation == OpDelete {
					assert.Nilf(t, ev.Data, "DELETE event %d must remain untouched", i)
					continue
				}
				if i == test.wantMergedIdx {
					assert.Equalf(t, "hello", ev.Data["DOC"], "event %d should have received the LOB", i)
				} else {
					assert.NotContainsf(t, ev.Data, "DOC", "event %d must not receive the LOB", i)
				}
			}
		})
	}
}

func TestValuesEqualMatchesSprintf(t *testing.T) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	values := []any{
		"5", "", "a",
		int64(5), int64(-1), int64(0),
		json.Number("5"), json.Number("5.0"),
		[]byte{},
		[]byte("a"), []byte(nil),
		nil,
		ts, ts.Add(time.Nanosecond), ts.In(time.FixedZone("X", 3600)),
		time.Now(), time.Now(),
		1.5,
	}
	for _, a := range values {
		for _, b := range values {
			want := fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
			assert.Equal(t, want, valuesEqual(a, b), "valuesEqual(%#v, %#v)", a, b)
		}
	}
}

func FuzzValuesEqualMatchesSprintf(f *testing.F) {
	f.Add("5", "5", int64(5), int64(5), int64(0))
	f.Add("a", "b", int64(-1), int64(1), int64(1))
	f.Fuzz(func(t *testing.T, s1, s2 string, i1, i2, nanos int64) {
		t1 := time.Unix(0, i1).UTC()
		t2 := time.Unix(0, i1+nanos).UTC()
		values := []any{
			s1, s2, i1, i2,
			json.Number(s1), json.Number(s2),
			[]byte(s1), []byte(s2),
			t1, t2, t1.In(time.FixedZone("X", int(nanos%86400))),
		}
		for _, a := range values {
			for _, b := range values {
				want := fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
				if got := valuesEqual(a, b); got != want {
					t.Fatalf("valuesEqual(%#v, %#v) = %v, want %v", a, b, got, want)
				}
			}
		}
	})
}

// pkMatchesSprintf is the previous pkMatches, kept as a benchmark reference.
func pkMatchesSprintf(data, pkValues map[string]any) bool {
	if len(pkValues) == 0 {
		return false
	}
	for k, pkVal := range pkValues {
		dataVal, ok := data[k]
		if !ok {
			return false
		}
		if fmt.Sprintf("%v", dataVal) != fmt.Sprintf("%v", pkVal) {
			return false
		}
	}
	return true
}

func BenchmarkPKMatches(b *testing.B) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	pk := map[string]any{
		"A": "abc", "B": int64(42), "C": ts, "D": ts.Add(time.Second), "E": json.Number("12.5"),
	}
	data := map[string]any{
		"A": "abc", "B": int64(42), "C": ts, "D": ts.Add(2 * time.Second), "E": json.Number("12.5"),
	}
	b.Run("new", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			pkMatches(data, pk)
		}
	})
	b.Run("sprintf", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			pkMatchesSprintf(data, pk)
		}
	})
}

// newLobAcc returns an accumulator of table S.T, column DOC, row ID=pk, holding
// the fragments, written at the redo position rs.
func newLobAcc(binary bool, pk string, rs string, frags ...LobFragment) *LobAccumulator {
	acc := &LobAccumulator{Schema: "S", Table: "T", Column: "DOC", IsBinary: binary, PKValues: map[string]any{"ID": pk}, Fragments: frags}
	acc.SetLastWrite(rs, 0)
	return acc
}

func lobFrag(offset int64, data string) LobFragment {
	return LobFragment{Offset: offset, Data: []byte(data)}
}

// TestLobAccumulatorTrimTo checks that a trim keeps the first N units: fragments
// past N are dropped and a fragment across N is cut. A trim that Oracle applied
// to a base value the accumulator does not hold returns false.
func TestLobAccumulatorTrimTo(t *testing.T) {
	tests := []struct {
		name   string
		binary bool
		frags  []LobFragment
		n      int64
		wantOK bool
		want   any // nil: the accumulator holds no value
	}{
		{name: "zero without fragments is empty", n: 0, wantOK: true, want: ""},
		{name: "zero without fragments is empty, binary", binary: true, n: 0, wantOK: true, want: []byte{}},
		{name: "zero with fragments clears", frags: []LobFragment{lobFrag(1, "hello"), lobFrag(6, "world")}, n: 0, wantOK: true, want: ""},
		{name: "zero with fragments clears, binary", binary: true, frags: []LobFragment{lobFrag(1, "\x01\x02")}, n: 0, wantOK: true, want: []byte{}},
		{name: "beyond the end keeps the value", frags: []LobFragment{lobFrag(1, "hello")}, n: 100, wantOK: true, want: "hello"},
		{name: "at the end keeps the value", frags: []LobFragment{lobFrag(1, "hello")}, n: 5, wantOK: true, want: "hello"},
		{name: "at a fragment boundary", frags: []LobFragment{lobFrag(1, "aaaaa"), lobFrag(6, "bbbbb")}, n: 5, wantOK: true, want: "aaaaa"},
		{name: "just after a fragment boundary", frags: []LobFragment{lobFrag(1, "aaaaa"), lobFrag(6, "bbbbb")}, n: 6, wantOK: true, want: "aaaaab"},
		{name: "inside a fragment", frags: []LobFragment{lobFrag(1, "aaaaa"), lobFrag(6, "bbbbb")}, n: 7, wantOK: true, want: "aaaaabb"},
		{name: "inside the first fragment", frags: []LobFragment{lobFrag(1, "aaaaa"), lobFrag(6, "bbbbb")}, n: 3, wantOK: true, want: "aaa"},
		{
			name:   "fragments out of order",
			frags:  []LobFragment{lobFrag(11, "ccccc"), lobFrag(1, "aaaaa"), lobFrag(6, "bbbbb")},
			n:      12,
			wantOK: true,
			want:   "aaaaabbbbbcc",
		},
		{
			name:   "an overwritten range is trimmed in both fragments",
			frags:  []LobFragment{lobFrag(1, "aaaaaaaaaa"), lobFrag(3, "XX")},
			n:      4,
			wantOK: true,
			want:   "aaXX",
		},
		{name: "a gap inside the kept range is space-filled", frags: []LobFragment{lobFrag(1, "ab"), lobFrag(6, "cd")}, n: 7, wantOK: true, want: "ab   cd"},
		{name: "no fragments, base unknown", n: 5, wantOK: false, want: nil},
		// The value is unknown, not 50 spaces.
		{name: "every fragment starts past N, base unknown", frags: []LobFragment{lobFrag(100, "late"), lobFrag(200, "later")}, n: 50, wantOK: false, want: nil},
		{name: "negative length", frags: []LobFragment{lobFrag(1, "hello")}, n: -1, wantOK: false, want: "hello"},
		{name: "binary cut", binary: true, frags: []LobFragment{{Offset: 1, Data: []byte{1, 2, 3, 4}}}, n: 2, wantOK: true, want: []byte{1, 2}},
		{name: "binary cut across fragments", binary: true, frags: []LobFragment{{Offset: 1, Data: []byte{1, 2}}, {Offset: 3, Data: []byte{3, 4}}}, n: 3, wantOK: true, want: []byte{1, 2, 3}},
		// A character is never cut in half. Characters outside the Basic
		// Multilingual Plane count as two units.
		{name: "text counts characters, not bytes", frags: []LobFragment{lobFrag(1, "aé漢b")}, n: 3, wantOK: true, want: "aé漢"},
		{name: "text, supplementary character counts as two", frags: []LobFragment{lobFrag(1, "a😀b")}, n: 3, wantOK: true, want: "a😀"},
		{name: "text, supplementary character is not split", frags: []LobFragment{lobFrag(1, "a😀b")}, n: 2, wantOK: true, want: "a"},
		{name: "binary counts bytes", binary: true, frags: []LobFragment{{Offset: 1, Data: []byte("é漢")}}, n: 3, wantOK: true, want: []byte("é\xe6")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			acc := &LobAccumulator{IsBinary: test.binary, Fragments: test.frags}
			assert.Equal(t, test.wantOK, acc.TrimTo(test.n))
			assert.Equal(t, test.want, acc.Assemble())
			assert.Equal(t, test.want != nil, acc.hasValue())
		})
	}
}

// TestLobAccumulatorWriteAfterTrim checks that a write after a trim is laid on
// the trimmed value.
func TestLobAccumulatorWriteAfterTrim(t *testing.T) {
	tests := []struct {
		name   string
		offset int64
		data   string
		want   string
	}{
		{name: "overwrite inside the kept value", offset: 3, data: "ZZ", want: "aaZZ"},
		{name: "append continues at the end", offset: 5, data: "ZZ", want: "aaaaZZ"},
		{name: "write past the end pads with spaces", offset: 8, data: "Z", want: "aaaa   Z"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			acc := &LobAccumulator{Fragments: []LobFragment{lobFrag(1, "aaaaaaaaaa")}}
			require.True(t, acc.TrimTo(4))
			acc.AddFragment(test.offset, []byte(test.data))
			assert.Equal(t, test.want, acc.Assemble())
		})
	}
	t.Run("clear then write", func(t *testing.T) {
		acc := &LobAccumulator{Fragments: []LobFragment{lobFrag(1, "old value that is long")}}
		require.True(t, acc.TrimTo(0))
		assert.Empty(t, acc.Assemble())
		acc.AddFragment(1, []byte("new"))
		assert.Equal(t, "new", acc.Assemble())
	})
	t.Run("clear then write, binary", func(t *testing.T) {
		acc := &LobAccumulator{IsBinary: true, Fragments: []LobFragment{{Offset: 1, Data: []byte{1, 2, 3}}}}
		require.True(t, acc.TrimTo(0))
		assert.Equal(t, []byte{}, acc.Assemble())
		acc.AddFragment(1, []byte{9})
		assert.Equal(t, []byte{9}, acc.Assemble())
	})
	t.Run("a longer trim does not bring the cut tail back", func(t *testing.T) {
		acc := &LobAccumulator{Fragments: []LobFragment{lobFrag(1, "abcdefghij")}}
		require.True(t, acc.TrimTo(6))
		require.True(t, acc.TrimTo(3))
		assert.Equal(t, "abc", acc.Assemble())
		require.True(t, acc.TrimTo(8))
		assert.Equal(t, "abc", acc.Assemble())
	})
}

func lobDMLUpdate(rs string, ssn int64, pk map[string]any, data map[string]any) *DMLEvent {
	return &DMLEvent{Operation: OpUpdate, Schema: "S", Table: "T", RSID: rs, SSN: ssn, OldValues: pk, Data: data}
}

const (
	lobRSEarly = "0x000003.00011d09.018c"
	lobRSLate  = "0x000003.00011d1a.00e0"
)

func stateOf(accs ...*LobAccumulator) *TxnLOBState {
	state := NewTxnLOBState()
	for _, acc := range accs {
		state.Accumulators[LobKey{Schema: acc.Schema, Table: acc.Table, Column: acc.Column, PKString: FormatPKString(acc.PKValues)}] = acc
	}
	return state
}

// TestMergeFinalInlineLOBValues checks which inline values are applied to the
// INSERT of row 10 by MergeFinalInlineLOBValues and by MergeInlineLOBValues,
// which skips an empty LOB placeholder. A keyless placeholder UPDATE is how
// Oracle logs the savepoint rollback of a LOB write: it must not blank the
// column of every INSERT of the table.
func TestMergeFinalInlineLOBValues(t *testing.T) {
	row10 := map[string]any{"ID": "10"}
	tests := []struct {
		name string
		lob  map[string]any
		pk   map[string]any
		// wantFinal and wantPlain are the DOC of row 10 and of row 11 after
		// MergeFinalInlineLOBValues and after MergeInlineLOBValues.
		wantFinal, wantPlain [2]any
	}{
		{name: "string", lob: map[string]any{"DOC": "small"}, pk: row10, wantFinal: [2]any{"small", "other-row"}, wantPlain: [2]any{"small", "other-row"}},
		{name: "NULL", lob: map[string]any{"DOC": nil}, pk: row10, wantFinal: [2]any{nil, "other-row"}, wantPlain: [2]any{nil, "other-row"}},
		{name: "empty string", lob: map[string]any{"DOC": ""}, pk: row10, wantFinal: [2]any{"", "other-row"}, wantPlain: [2]any{"", "other-row"}},
		{name: "empty CLOB, only the final merge applies it", lob: map[string]any{"DOC": []byte{}}, pk: row10, wantFinal: [2]any{[]byte{}, "other-row"}, wantPlain: [2]any{"placeholder", "other-row"}},
		{name: "empty CLOB without key values is not applied", lob: map[string]any{"DOC": []byte{}}, pk: map[string]any{}, wantFinal: [2]any{"placeholder", "other-row"}, wantPlain: [2]any{"placeholder", "other-row"}},
		{name: "empty CLOB with nil key values is not applied", lob: map[string]any{"DOC": []byte{}}, pk: nil, wantFinal: [2]any{"placeholder", "other-row"}, wantPlain: [2]any{"placeholder", "other-row"}},
		{name: "string without key values applies to every INSERT", lob: map[string]any{"DOC": "new"}, pk: map[string]any{}, wantFinal: [2]any{"new", "new"}, wantPlain: [2]any{"new", "new"}},
	}
	newInserts := func() []*DMLEvent {
		return []*DMLEvent{
			{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "10", "DOC": "placeholder"}},
			{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "11", "DOC": "other-row"}},
		}
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, final := range []bool{true, false} {
				evs := newInserts()
				var merged bool
				want, name := test.wantPlain, "MergeInlineLOBValues"
				if final {
					merged = MergeFinalInlineLOBValues(test.lob, "S", "T", test.pk, evs, nil)
					want, name = test.wantFinal, "MergeFinalInlineLOBValues"
				} else {
					merged = MergeInlineLOBValues(test.lob, "S", "T", test.pk, evs, nil)
				}
				// An INSERT of the table matched, even when the placeholder was not applied.
				assert.True(t, merged, name)
				assert.Equal(t, want[0], evs[0].Data["DOC"], "%s: row 10", name)
				assert.Equal(t, want[1], evs[1].Data["DOC"], "%s: row 11", name)
			}
		})
	}

	t.Run("no INSERT of the row", func(t *testing.T) {
		evs := newInserts()
		assert.False(t, MergeFinalInlineLOBValues(map[string]any{"DOC": "x"}, "S", "T", map[string]any{"ID": "99"}, evs, nil))
		assert.Equal(t, "placeholder", evs[0].Data["DOC"])
	})
}

// assertInlineDropped checks that DropSupersededInlineLOBs removed the DOC
// column of ev, or kept want.
func assertInlineDropped(t *testing.T, kept map[string]any, dropped bool, want map[string]any) {
	t.Helper()
	if dropped {
		assert.NotContains(t, kept, "DOC")
	} else {
		assert.Equal(t, want, kept)
	}
}

// TestDropSupersededInlineLOBs checks when an inline UPDATE of a column is
// dropped because an out-of-row write to the same column is final.
func TestDropSupersededInlineLOBs(t *testing.T) {
	pk := map[string]any{"ID": "10"}

	t.Run("redo position", func(t *testing.T) {
		values := map[string]any{"string": "small", "NULL": nil, "empty LOB": []byte{}}
		tests := []struct {
			name              string
			writeRS, inlineRS string
			dropped           bool
		}{
			{name: "inline before the write", writeRS: lobRSLate, inlineRS: lobRSEarly, dropped: true},
			{name: "inline after the write", writeRS: lobRSEarly, inlineRS: lobRSLate, dropped: false},
			{name: "write position unknown", writeRS: "", inlineRS: lobRSLate, dropped: true},
			{name: "inline position unknown", writeRS: lobRSEarly, inlineRS: "", dropped: true},
			{name: "both unknown", writeRS: "", inlineRS: "", dropped: true},
		}
		for name, value := range values {
			for _, test := range tests {
				t.Run(name+"/"+test.name, func(t *testing.T) {
					state := stateOf(newLobAcc(false, "10", test.writeRS, lobFrag(1, "large")))
					ev := lobDMLUpdate(test.inlineRS, 0, pk, map[string]any{"DOC": value})
					assertInlineDropped(t, DropSupersededInlineLOBs(state, ev), test.dropped, map[string]any{"DOC": value})
				})
			}
		}

		t.Run("an accumulator that holds no value does not supersede", func(t *testing.T) {
			state := stateOf(newLobAcc(false, "10", lobRSLate))
			ev := lobDMLUpdate(lobRSEarly, 0, pk, map[string]any{"DOC": "small"})
			assert.Equal(t, map[string]any{"DOC": "small"}, DropSupersededInlineLOBs(state, ev))
		})
		t.Run("a trim to zero supersedes", func(t *testing.T) {
			acc := newLobAcc(false, "10", lobRSLate, lobFrag(1, "large"))
			require.True(t, acc.TrimTo(0))
			ev := lobDMLUpdate(lobRSEarly, 0, pk, map[string]any{"DOC": "small"})
			assert.NotContains(t, DropSupersededInlineLOBs(stateOf(acc), ev), "DOC")
		})
		t.Run("only the superseded column is dropped", func(t *testing.T) {
			state := stateOf(newLobAcc(false, "10", lobRSLate, lobFrag(1, "large")))
			ev := lobDMLUpdate(lobRSEarly, 0, pk, map[string]any{"DOC": "small", "OTHER": "x"})
			assert.Equal(t, map[string]any{"OTHER": "x"}, DropSupersededInlineLOBs(state, ev))
			assert.Equal(t, map[string]any{"DOC": "small", "OTHER": "x"}, ev.Data, "the event is not modified")
		})
		t.Run("same record, SSN decides", func(t *testing.T) {
			acc := newLobAcc(false, "10", lobRSEarly, lobFrag(1, "large"))
			acc.SetLastWrite(lobRSEarly, 1)
			ev := lobDMLUpdate(lobRSEarly, 2, pk, map[string]any{"DOC": "small"})
			assert.Equal(t, map[string]any{"DOC": "small"}, DropSupersededInlineLOBs(stateOf(acc), ev))
			acc.SetLastWrite(lobRSEarly, 3)
			assert.NotContains(t, DropSupersededInlineLOBs(stateOf(acc), ev), "DOC")
		})
	})

	// The lookup by key and the scan must agree, and an UPDATE whose WHERE
	// cannot be matched keeps its inline value.
	t.Run("key lookup", func(t *testing.T) {
		tests := []struct {
			name string
			// accPK is the PK of the locator, evPK the WHERE of the UPDATE.
			accPK, evPK map[string]any
			dropped     bool
		}{
			{name: "same PK formatting, direct lookup", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ID": "10"}, dropped: true},
			{name: "int64 against string, direct lookup", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ID": int64(10)}, dropped: true},
			{name: "WHERE has more columns, scan", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ID": "10", "TAG": "t"}, dropped: true},
			{name: "WHERE has ROWID too, scan", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ID": "10", "ROWID": "AAAB"}, dropped: true},
			{name: "locator has more columns, no match", accPK: map[string]any{"ID": "10", "TAG": "t"}, evPK: map[string]any{"ID": "10"}, dropped: false},
			{name: "different row", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ID": "11"}, dropped: false},
			{name: "ROWID only in the WHERE", accPK: map[string]any{"ID": "10"}, evPK: map[string]any{"ROWID": "AAAB"}, dropped: false},
			{name: "ROWID only in the locator", accPK: map[string]any{}, evPK: map[string]any{"ID": "10"}, dropped: false},
			{name: "ROWID only on both sides", accPK: map[string]any{}, evPK: map[string]any{"ROWID": "AAAB"}, dropped: false},
			// An UPDATE with no WHERE values has the key "", which matches nothing.
			{name: "no WHERE columns, locator without PK", accPK: map[string]any{}, evPK: nil, dropped: false},
			{name: "no WHERE columns, locator with PK", accPK: map[string]any{"ID": "10"}, evPK: nil, dropped: false},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				acc := newLobAcc(false, "x", lobRSLate, lobFrag(1, "large"))
				acc.PKValues = test.accPK
				state := stateOf(acc)
				ev := lobDMLUpdate(lobRSEarly, 0, test.evPK, map[string]any{"DOC": "small"})
				assertInlineDropped(t, DropSupersededInlineLOBs(state, ev), test.dropped, map[string]any{"DOC": "small"})

				scanned := state.scanForInlineLOB(nil, ev, "DOC")
				assert.Equal(t, test.dropped, scanned != nil && scanned.supersedes(ev), "the scan and the direct lookup disagree")
			})
		}
	})
}

// TestMergeLOBsInlineLaterWins covers Pass 2 of MergeLOBsIntoDMLEvents: an
// inline UPDATE after the out-of-row write keeps its value, and an earlier one
// is overwritten.
func TestMergeLOBsInlineLaterWins(t *testing.T) {
	pk := map[string]any{"ID": "10", "TAG": "t"}
	values := map[string]any{"string": "small", "NULL": nil, "empty LOB": []byte{}}
	tests := []struct {
		name              string
		insert            bool
		writeRS, inlineRS string
		wantLarge         bool
	}{
		{name: "committed row, inline later", writeRS: lobRSEarly, inlineRS: lobRSLate, wantLarge: false},
		{name: "committed row, inline earlier", writeRS: lobRSLate, inlineRS: lobRSEarly, wantLarge: true},
		{name: "committed row, inline position unknown", writeRS: lobRSEarly, inlineRS: "", wantLarge: true},
		{name: "committed row, write position unknown", writeRS: "", inlineRS: lobRSLate, wantLarge: true},
		{name: "with INSERT, inline later", insert: true, writeRS: lobRSEarly, inlineRS: lobRSLate, wantLarge: false},
		{name: "with INSERT, inline earlier", insert: true, writeRS: lobRSLate, inlineRS: lobRSEarly, wantLarge: true},
		{name: "with INSERT, inline position unknown", insert: true, writeRS: lobRSEarly, inlineRS: "", wantLarge: true},
		{name: "with INSERT, write position unknown", insert: true, writeRS: "", inlineRS: lobRSLate, wantLarge: true},
	}
	for name, value := range values {
		for _, test := range tests {
			t.Run(name+"/"+test.name, func(t *testing.T) {
				acc := newLobAcc(false, "10", test.writeRS, lobFrag(1, "large"))
				acc.PKValues = pk
				inline := lobDMLUpdate(test.inlineRS, 0, pk, map[string]any{"DOC": value})
				events := []*DMLEvent{inline}
				if test.insert {
					events = []*DMLEvent{{Operation: OpInsert, Schema: "S", Table: "T", Data: map[string]any{"ID": "10", "TAG": "t"}}, inline}
				}
				state := stateOf(acc)
				unmerged := MergeLOBsIntoDMLEvents(state, events, nil)
				assert.Empty(t, unmerged, "the accumulator counts as merged either way")

				if test.insert {
					// Pass 1 puts the assembled value into the INSERT. A later write
					// also replaces the inline value, so the UPDATE cannot deliver a
					// stale one.
					assert.Equal(t, "large", events[0].Data["DOC"])
					if test.wantLarge {
						assert.Equal(t, "large", inline.Data["DOC"])
					} else {
						assert.Equal(t, value, inline.Data["DOC"], "the inline UPDATE is not modified")
					}
					assert.Equal(t, test.wantLarge, state.CoveredByInsert(inline))
					return
				}
				if test.wantLarge {
					assert.Equal(t, "large", inline.Data["DOC"])
				} else {
					assert.Equal(t, value, inline.Data["DOC"])
				}
			})
		}
	}
}

// TestMergeLOBsCommittedRowInlineThenOtherColumnUpdate checks that a committed
// row's CLOB, written out of row and then set inline, is not carried by an
// UPDATE of another column, whichever side of the inline UPDATE it falls on.
func TestMergeLOBsCommittedRowInlineThenOtherColumnUpdate(t *testing.T) {
	pk := map[string]any{"ID": "10", "TAG": "t"}
	tests := []struct {
		name     string
		tagFirst bool
	}{
		{name: "large, small, tag"},
		{name: "large, tag, small", tagFirst: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			acc := newLobAcc(false, "10", lobRSEarly, lobFrag(1, "large"))
			acc.PKValues = pk
			small := lobDMLUpdate(lobRSLate, 0, pk, map[string]any{"DOC": "small"})
			tagEv := lobDMLUpdate("0x000003.00011d30.0010", 0, pk, map[string]any{"TAG": "t2"})
			events := []*DMLEvent{small, tagEv}
			if test.tagFirst {
				tagEv.RSID = "0x000003.00011d10.0010"
				events = []*DMLEvent{tagEv, small}
			}
			unmerged := MergeLOBsIntoDMLEvents(stateOf(acc), events, nil)
			assert.Empty(t, unmerged)
			assert.Equal(t, "small", small.Data["DOC"])
			assert.NotContains(t, tagEv.Data, "DOC", "the TAG update must not carry the earlier large value")
		})
	}
}

// lobLookupFixture builds n accumulators and n inline UPDATEs of the same
// rows. The UPDATEs match by key, or only by scan when matchByKey is false.
func lobLookupFixture(n int, matchByKey bool) (*TxnLOBState, []*DMLEvent) {
	state := NewTxnLOBState()
	events := make([]*DMLEvent, n)
	for i := range n {
		id := fmt.Sprint(i)
		acc := newLobAcc(false, id, lobRSLate, lobFrag(1, "large"))
		state.Accumulators[LobKey{Schema: "S", Table: "T", Column: "DOC", PKString: FormatPKString(acc.PKValues)}] = acc
		pk := map[string]any{"ID": id}
		if !matchByKey {
			pk["TAG"] = "t"
		}
		events[i] = lobDMLUpdate(lobRSEarly, 0, pk, map[string]any{"DOC": "small"})
	}
	return state, events
}

// BenchmarkDropSupersededInlineLOBs measures one pass over n inline UPDATEs
// against n accumulators: linear in n by key, quadratic by scan.
func BenchmarkDropSupersededInlineLOBs(b *testing.B) {
	for _, n := range []int{1000, 4000} {
		for _, byKey := range []bool{true, false} {
			name := fmt.Sprintf("n=%d/byKey=%v", n, byKey)
			state, events := lobLookupFixture(n, byKey)
			b.Run(name, func(b *testing.B) {
				for b.Loop() {
					for _, ev := range events {
						if _, has := DropSupersededInlineLOBs(state, ev)["DOC"]; has {
							b.Fatal("not dropped")
						}
					}
				}
			})
		}
	}
}

// TestMergeLOBsTimestampPK checks that a locator carrying a TIMESTAMP and a
// DATE merges into the INSERT of its own row and not into a row that differs
// only in the timestamp. Locator and INSERT values come from the real parsers.
func TestMergeLOBsTimestampPK(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)

	insert := func(id, ts string) *DMLEvent {
		sql := `insert into "S"."T"("ID","EV_TIME","D","NAME") values ('` + id + `',TO_TIMESTAMP('` + ts + `'),TO_DATE('2026-12-14 00:00:00', 'YYYY-MM-DD HH24:MI:SS'),'n');`
		newVals, _, err := ScanSQLCommand(sql, &conv)
		require.NoError(t, err)
		return &DMLEvent{Schema: "S", Table: "T", Operation: OpInsert, Data: newVals}
	}
	locator := func(ts string) *LobAccumulator {
		sql := `DECLARE loc_c CLOB; BEGIN select "BODY" into loc_c from "S"."T" where "ID" = '1' and "EV_TIME" = TO_TIMESTAMP('` + ts + `') and "D" = TO_DATE('2026-12-14 00:00:00', 'YYYY-MM-DD HH24:MI:SS') and "NAME" = 'n' and ROWID = 'AAAXxx' for update;`
		info, err := ParseSelectLobLocator(sql, &conv)
		require.NoError(t, err)
		require.NoError(t, info.WhereErr)
		acc := &LobAccumulator{Schema: info.Schema, Table: info.Table, Column: info.Column, PKValues: info.PKValues}
		acc.AddFragment(1, []byte("payload"))
		return acc
	}
	run := func(acc *LobAccumulator, events []*DMLEvent) []*LobAccumulator {
		state := NewTxnLOBState()
		state.Accumulators[LobKey{Schema: "S", Table: "T", Column: "BODY"}] = acc
		return MergeLOBsIntoDMLEvents(state, events, nil)
	}

	const tsA, tsB, tsC = "2026-12-14 17:03:29.734480000", "2026-12-14 17:03:29.734481000", "2026-12-14 17:03:30.000000000"

	t.Run("merges into the row with the same timestamp only", func(t *testing.T) {
		evA, evB := insert("1", tsA), insert("1", tsB)
		assert.Empty(t, run(locator(tsB), []*DMLEvent{evA, evB}))
		assert.NotContains(t, evA.Data, "BODY")
		assert.Equal(t, "payload", evB.Data["BODY"])

		evA, evB = insert("1", tsA), insert("1", tsB)
		assert.Empty(t, run(locator(tsA), []*DMLEvent{evA, evB}))
		assert.Equal(t, "payload", evA.Data["BODY"])
		assert.NotContains(t, evB.Data, "BODY")
	})

	t.Run("no row with that timestamp stays unmerged", func(t *testing.T) {
		evA, evB := insert("1", tsA), insert("1", tsB)
		unmerged := run(locator(tsC), []*DMLEvent{evA, evB})
		require.Len(t, unmerged, 1)
		assert.NotContains(t, evA.Data, "BODY")
		assert.NotContains(t, evB.Data, "BODY")
		assert.Equal(t, time.Date(2026, 12, 14, 17, 3, 30, 0, time.UTC), unmerged[0].PKValues["EV_TIME"])
		assert.Equal(t, time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), unmerged[0].PKValues["D"])
	})
}

// A transaction that rewrites a CLOB gives fragments that overlap. Assembling
// them must not need much more memory than the value itself.
//
// Do not call t.Parallel: MemStats counts the allocations of all goroutines in
// the process, so a test that runs at the same time adds to the count.
func TestAssembleOverlappingTextMemory(t *testing.T) {
	const size = 1 << 20
	value := strings.Repeat("a", size)

	acc := &LobAccumulator{}
	acc.AddFragment(1, []byte(strings.Repeat("b", size)))
	acc.AddFragment(1, []byte(value))

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	got := acc.Assemble()
	runtime.ReadMemStats(&after)

	require.Equal(t, value, got)
	allocated := after.TotalAlloc - before.TotalAlloc
	assert.LessOrEqual(t, allocated, uint64(3*size), "allocated %d bytes for a %d byte value", allocated, size)
}

func TestAssembleOverlappingText(t *testing.T) {
	type frag struct {
		offset int64
		data   string
	}
	tests := []struct {
		name  string
		frags []frag
		want  string
	}{
		{
			name:  "full rewrite, later wins",
			frags: []frag{{1, "aaaa"}, {1, "bbbb"}},
			want:  "bbbb",
		},
		{
			name:  "later write in the middle splits the earlier one",
			frags: []frag{{1, "abcdefgh"}, {3, "XY"}},
			want:  "abXYefgh",
		},
		{
			name:  "earlier write shows through on both sides of several later ones",
			frags: []frag{{1, "abcdefghij"}, {2, "X"}, {5, "YZ"}, {10, "W"}},
			want:  "aXcdYZghiW",
		},
		{
			name:  "three layers, the latest wins each position",
			frags: []frag{{1, "aaaaaa"}, {2, "bbbb"}, {3, "cc"}},
			want:  "abccba",
		},
		{
			name:  "later write extends past the earlier one",
			frags: []frag{{1, "abcd"}, {3, "XYZW"}},
			want:  "abXYZW",
		},
		{
			name:  "overlap and a gap, the gap is space-filled",
			frags: []frag{{1, "abcd"}, {2, "X"}, {8, "end"}},
			want:  "aXcd   end",
		},
		{
			name:  "multi-byte characters are placed by character offset",
			frags: []frag{{1, "日本語😀é"}, {2, "X"}, {4, "ñ"}},
			want:  "日X語ñé",
		},
		{
			name:  "later multi-byte write over ASCII",
			frags: []frag{{1, "abcdef"}, {3, "😀日"}},
			want:  "ab😀日ef",
		},
		{
			name:  "identical ranges written three times",
			frags: []frag{{1, "one"}, {1, "two"}, {1, "six"}},
			want:  "six",
		},
		{
			name:  "empty write past the end extends the value with spaces",
			frags: []frag{{1, "abcd"}, {2, "X"}, {7, ""}},
			want:  "aXcd  ",
		},
		{
			name:  "empty write inside the data changes nothing",
			frags: []frag{{1, "abcd"}, {2, "XY"}, {3, ""}},
			want:  "aXYd",
		},
		{
			// The non-overlap path keeps bytes as they are, so this path must too.
			name:  "invalid UTF-8 bytes are kept, one character each",
			frags: []frag{{1, "ab\xffcd"}, {1, "X"}},
			want:  "Xb\xffcd",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			acc := &LobAccumulator{}
			for _, f := range tc.frags {
				acc.AddFragment(f.offset, []byte(f.data))
			}
			assert.Equal(t, tc.want, acc.Assemble())
		})
	}
}

// TestAssembleOverlappingTextMatchesRunePlacement checks the overlap path
// against a reference that places every character of every fragment in
// arrival order, on pseudo-random fragments.
func TestAssembleOverlappingTextMatchesRunePlacement(t *testing.T) {
	alphabet := []rune("ab'é日😀")
	rng := rand.New(rand.NewSource(1))
	for i := range 500 {
		acc := &LobAccumulator{}
		var ref []rune
		for range 1 + rng.Intn(8) {
			start := rng.Intn(30)
			chars := make([]rune, rng.Intn(12))
			for j := range chars {
				chars[j] = alphabet[rng.Intn(len(alphabet))]
			}
			acc.AddFragment(int64(start)+1, []byte(string(chars)))
			for len(ref) < start+len(chars) {
				ref = append(ref, ' ')
			}
			copy(ref[start:], chars)
		}
		require.Equal(t, string(ref), acc.Assemble(), "case %d: fragments %v", i, acc.Fragments)
	}
}

func BenchmarkAssembleOverlappingText(b *testing.B) {
	const size = 1 << 20
	b.Run("rewrite", func(b *testing.B) {
		acc := &LobAccumulator{}
		acc.AddFragment(1, []byte(strings.Repeat("b", size)))
		acc.AddFragment(1, []byte(strings.Repeat("a", size)))
		b.SetBytes(size)
		b.ReportAllocs()
		for b.Loop() {
			_ = acc.Assemble()
		}
	})
	// Many small writes over one large value must not be quadratic.
	for _, tc := range []struct{ name, base string }{
		{"scattered-ascii", "b"},
		{"scattered-multibyte", "é"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			acc := &LobAccumulator{}
			acc.AddFragment(1, []byte(strings.Repeat(tc.base, size)))
			for i := range 2000 {
				acc.AddFragment(int64(i*500)+1, []byte("xyz"))
			}
			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				_ = acc.Assemble()
			}
		})
	}
}
