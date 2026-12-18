// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package lobscenario

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func TestCompactLOB(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"short", "abc", "abc"},
		{"empty", "", ""},
		{"run", "bbbbbbbbbbbbbbbbbbbb", "20x'b'"},
		{"below the run length", "bbbbbbbbbbbbbbb", "bbbbbbbbbbbbbbb"},
		{"two runs", "bbbbbbbbbbbbbbbbbbbbaaaaaaaaaaaaaaaaaaaaaaaa", "20x'b' + 24x'a'"},
		{"text around a run", "xxbbbbbbbbbbbbbbbbbbbby'z", `'xx' + 20x'b' + 'y\'z'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, CompactLOB(test.in))
		})
	}
}

func TestExpandCLOB(t *testing.T) {
	tests := []struct {
		name, in    string
		want        string
		errContains string
	}{
		{name: "run", in: "5x'A'", want: "AAAAA"},
		{name: "text", in: `'it\'s'`, want: "it's"},
		{name: "two runs", in: "20x'b' + 24x'a'", want: strings.Repeat("b", 20) + strings.Repeat("a", 24)},
		{name: "text around a run", in: `'xx' + 20x'b' + 'y\'z'`, want: "xx" + strings.Repeat("b", 20) + "y'z"},
		{name: "blocks", in: "blocks('y', 600)", want: strings.Repeat("y", 250) + strings.Repeat("z", 250) + strings.Repeat("a", 100)},
		{name: "empty", in: "", errContains: "empty value"},
		{name: "bare text", in: "abc", errContains: "cannot read"},
		{name: "no plus", in: "5x'a' 5x'b'", errContains: "expected +"},
		{name: "unterminated", in: "'abc", errContains: "unterminated"},
		{name: "too large", in: "999999999x'a'", errContains: "too large"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ExpandCLOB(test.in)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestExpandBLOB(t *testing.T) {
	tests := []struct {
		name, in    string
		want        []byte
		errContains string
	}{
		{name: "run", in: "4x41", want: []byte("AAAA")},
		{name: "hex", in: "deadbeef", want: []byte{0xde, 0xad, 0xbe, 0xef}},
		{name: "run and hex", in: "3x00 + 0a0b", want: []byte{0, 0, 0, 0x0a, 0x0b}},
		{name: "empty", in: "", errContains: "empty value"},
		{name: "odd hex", in: "abc", errContains: "cannot read"},
		{name: "too large", in: "999999999x41", errContains: "too large"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ExpandBLOB(test.in)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

// TestExpandRoundTrip checks that the expansion is the inverse of the compact
// notation, including the values of blk and blkb.
func TestExpandRoundTrip(t *testing.T) {
	var blobBlocks []byte
	for i := range 4100 {
		blobBlocks = append(blobBlocks, byte(0x36+53*(i/250)))
	}
	for _, s := range []string{
		strings.Repeat("a", 5000),
		strings.Repeat("x", 100) + "mid'dle\\" + strings.Repeat("y", 40),
		strings.Repeat("a", 250) + strings.Repeat("b", 250) + strings.Repeat("c", 17),
	} {
		got, err := ExpandCLOB(CompactLOB(s))
		require.NoError(t, err, CompactLOB(s))
		assert.Equal(t, s, got)
	}
	for _, b := range [][]byte{blobBlocks, {0xde, 0xad}, append([]byte{1, 2, 3}, make([]byte, 40)...)} {
		got, err := ExpandBLOB(CompactBLOB(b))
		require.NoError(t, err, CompactBLOB(b))
		assert.Equal(t, b, got)
	}
}

func TestSQL(t *testing.T) {
	got := SQL(t, `create table {{table}} (id number) {{lob_storage}};
/
{{prefix_insert}}
/
{{supplemental_logging}}
/
declare x number; begin null; end;
/
insert into {{table}} (id, clobcol, blobcol) values (1, {{bind:5x'A'}}, {{bind_raw:3xff}});
/
update {{table}} set clobcol = {{bind:'b'}} where id = 1
/
`, "S1", Combo{"securefile", LoggingKeyOnly})
	assert.Equal(t, []Stmt{
		{SQL: "create table S1.LOBT (id number) store as securefile"},
		{SQL: "alter table S1.LOBT add supplemental log data (primary key) columns"},
		{SQL: "declare x number; begin null; end;"},
		{SQL: "insert into S1.LOBT (id, clobcol, blobcol) values (1, :1, :2)", Args: []any{"AAAAA", []byte{0xff, 0xff, 0xff}}},
		{SQL: "update S1.LOBT set clobcol = :1 where id = 1", Args: []any{"b"}},
	}, got)
}

func TestShapeLike(t *testing.T) {
	msg := func(op replication.OpType, data map[string]any) *replication.MessageEvent {
		return &replication.MessageEvent{Operation: op, Data: data}
	}
	golden := `{"op":"update","data":{"CLOBCOL":"abc","ID":"1"}}
{"op":"update","data":{"CLOBCOL":null,"ID":"2"}}
`
	t.Run("drops the columns the replay does not have", func(t *testing.T) {
		got := ShapeLike(t, []*replication.MessageEvent{
			msg(replication.MessageOperationUpdate, map[string]any{"CLOBCOL": "abc", "ID": "1", "TAG": nil}),
			msg(replication.MessageOperationUpdate, map[string]any{"CLOBCOL": nil, "ID": "2", "TAG": nil}),
		}, golden)
		require.Len(t, got, 2)
		assert.Equal(t, map[string]any{"CLOBCOL": "abc", "ID": "1"}, got[0].Data)
		assert.Equal(t, map[string]any{"CLOBCOL": nil, "ID": "2"}, got[1].Data)
	})
	t.Run("returns other messages as they are", func(t *testing.T) {
		in := []*replication.MessageEvent{
			msg(replication.MessageOperationUpdate, map[string]any{"CLOBCOL": "other", "ID": "1", "TAG": nil}),
			msg(replication.MessageOperationUpdate, map[string]any{"CLOBCOL": nil, "ID": "2"}),
		}
		assert.Equal(t, in, ShapeLike(t, in, golden))
	})
}
