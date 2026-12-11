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
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// These tests replay LogMiner row sequences, as Oracle 23ai produces them with
// lob_enabled: true, for transactions that write a row's CLOB more than once or
// rewrite the CLOB of an already committed row. They assert the emitted value is
// the last one written. Statements are reduced to table TESTDB.T(ID, TAG, DOC);
// integration_lob_values_test.go covers the same shapes against a real database.

const lobValuesLocator = `DECLARE
 loc_c CLOB;
 buf_c VARCHAR2(6156);
 loc_b BLOB;
 buf_b RAW(6156);
 loc_nc NCLOB;
 buf_nc NVARCHAR2(6156);
BEGIN
 select "DOC" into loc_c from "TESTDB"."T" where "ID" = '10' and "TAG" = 't' for update;`

func lobValuesTrim(n int) string {
	return "\n  dbms_lob.trim(loc_c, " + strconv.Itoa(n) + ");\nEND;\n\n"
}

// publishLOBValuesTxn feeds events (one transaction "tx") to a fresh LOB-enabled
// miner, commits it and returns the messages published.
func publishLOBValuesTxn(t *testing.T, events ...*sqlredo.RedoEvent) []*replication.MessageEvent {
	t.Helper()
	ctx := t.Context()
	lm, pub, _ := newLOBReplayMiner(t)
	lm.cfg.LOBEnabled = true

	require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{SCN: 99, TransactionID: "tx", Operation: sqlredo.OpStart}))
	for _, ev := range events {
		require.NoError(t, lm.processRedoEvent(ctx, ev))
	}
	require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{SCN: 500, TransactionID: "tx", Operation: sqlredo.OpCommit}))
	require.NotEmpty(t, pub.messages, "nothing was published")
	return pub.messages
}

// runLOBValuesTxn commits events as one transaction and returns the last
// message published that carries a row ID.
func runLOBValuesTxn(t *testing.T, events ...*sqlredo.RedoEvent) map[string]any {
	t.Helper()
	var last map[string]any
	msgs := publishLOBValuesTxn(t, events...)
	for _, m := range msgs {
		data, ok := m.Data.(map[string]any)
		require.True(t, ok)
		if _, hasID := data["ID"]; hasID {
			last = data
		}
	}
	require.NotNil(t, last, "no message carried the row ID: %v", msgs)
	return last
}

// INSERT (EMPTY_CLOB), UPDATE setting a small inline value, then an out-of-row
// rewrite. The out-of-row value is the last one written, so it wins.
func TestLOBValuesInlineThenOutOfRowRewrite(t *testing.T) {
	v1a, v1b := strings.Repeat("B", 6), strings.Repeat("C", 4)
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = 'small-inline-v0' where "ID" = '10' and "TAG" = 't';`),
		lobEv(102, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(103, "tx", v1a, 1),
		lobWriteEv(104, "tx", v1b, 7),
		lobEv(105, "tx", sqlredo.OpLobTrim, lobValuesTrim(10)),
	)
	assert.Equal(t, v1a+v1b, row["DOC"])
}

// INSERT, UPDATE setting DOC to NULL, UPDATE setting DOC to EMPTY_CLOB(), then
// an out-of-row write. The earlier inline NULL must not overwrite the written value.
func TestLOBValuesNullThenOutOfRowRewrite(t *testing.T) {
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = NULL where "ID" = '10' and "TAG" = 't';`),
		lobEv(102, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = EMPTY_CLOB() where "ID" = '10' and "TAG" = 't';`),
		lobEv(103, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(104, "tx", "final-value", 1),
		lobEv(105, "tx", sqlredo.OpLobTrim, lobValuesTrim(11)),
	)
	assert.Equal(t, "final-value", row["DOC"])
}

// A long value, then a second locator writes a SHORTER value and trims to its
// length. No tail of the first value may remain.
func TestLOBValuesLongThenShorterRewrite(t *testing.T) {
	v0 := strings.Repeat("A", 30)
	v1 := "short-v1"
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(102, "tx", v0[:20], 1),
		lobWriteEv(103, "tx", v0[20:], 21),
		lobEv(104, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(105, "tx", v1, 1),
		lobEv(106, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(v1))),
	)
	assert.Equal(t, v1, row["DOC"])
}

// Rewriting to a LONGER value replaces the earlier one entirely.
func TestLOBValuesShortThenLongerRewrite(t *testing.T) {
	v0 := "short-v0"
	v1 := strings.Repeat("Z", 30)
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(102, "tx", v0, 1),
		lobEv(103, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(104, "tx", v1, 1),
		lobEv(105, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(v1))),
	)
	assert.Equal(t, v1, row["DOC"])
}

// A second locator whose write starts past offset 1 continues the value
// (append), so the earlier fragments must be kept.
func TestLOBValuesAppendContinuation(t *testing.T) {
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(102, "tx", "aaaaa", 1),
		lobEv(103, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		lobWriteEv(104, "tx", "bbbbb", 6),
	)
	assert.Equal(t, "aaaaabbbbb", row["DOC"])
}

// An out-of-row write followed by a LATER inline UPDATE: the inline value wins.
// RS_ID orders the two.
func TestLOBValuesOutOfRowThenInlineRewrite(t *testing.T) {
	withRS := func(ev *sqlredo.RedoEvent, rs string) *sqlredo.RedoEvent {
		ev.RSID.Valid, ev.RSID.String = true, rs
		return ev
	}
	row := runLOBValuesTxn(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator),
		withRS(lobWriteEv(102, "tx", "big-out-of-row-v0", 1), " 0x000001.00000010.0010 "),
		withRS(lobEv(103, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = 'small-v1' where "ID" = '10' and "TAG" = 't';`), " 0x000001.00000020.0010 "),
	)
	assert.Equal(t, "small-v1", row["DOC"])
}

// lobValuesLocatorFor is the SELECT_LOB_LOCATOR of row id (PK ID, TAG).
func lobValuesLocatorFor(id string) string {
	return strings.Replace(lobValuesLocator, "'10'", "'"+id+"'", 1)
}

// runLOBValuesTxnRows commits events as one transaction and returns, per row ID,
// the last DOC value of any message carrying that ID and the messages' operations.
func runLOBValuesTxnRows(t *testing.T, events ...*sqlredo.RedoEvent) (docs map[string]any, ops map[string][]string) {
	t.Helper()
	docs, ops = map[string]any{}, map[string][]string{}
	for _, m := range publishLOBValuesTxn(t, events...) {
		data, ok := m.Data.(map[string]any)
		require.True(t, ok)
		id := fmt.Sprint(data["ID"])
		ops[id] = append(ops[id], m.Operation.String())
		if doc, has := data["DOC"]; has {
			docs[id] = doc
		}
	}
	return docs, ops
}

// A transaction INSERTs row 21 with a large CLOB and rewrites the out-of-row
// CLOB of committed row 20, which has no DML UPDATE in the redo. Row 20's CLOB
// must be delivered as its own UPDATE and not merged into row 21.
func TestLOBValuesInsertAndRewriteOtherCommittedRow(t *testing.T) {
	docs, ops := runLOBValuesTxnRows(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("21")),
		lobWriteEv(102, "tx", "row-21-value", 1),
		lobEv(103, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")),
		lobWriteEv(104, "tx", "row-20-new-value-longer", 1),
		lobEv(105, "tx", sqlredo.OpLobTrim, lobValuesTrim(23)),
	)
	assert.Equal(t, "row-21-value", docs["21"], "row 21 must keep its own value")
	assert.Equal(t, "row-20-new-value-longer", docs["20"], "row 20's rewrite must be delivered")
	assert.Equal(t, []string{"update"}, ops["20"], "row 20's change is delivered as an UPDATE")
}

// As above, but the transaction updates a non-LOB column of row 21 instead of
// inserting it.
func TestLOBValuesNonLOBUpdateAndRewriteOtherCommittedRow(t *testing.T) {
	docs, _ := runLOBValuesTxnRows(t,
		lobEv(100, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '21' and "TAG" = 't';`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")),
		lobWriteEv(102, "tx", "row-20-new-value", 1),
		lobEv(103, "tx", sqlredo.OpLobTrim, lobValuesTrim(16)),
	)
	assert.NotContains(t, docs, "21", "row 21's TAG update must not receive row 20's CLOB")
	assert.Equal(t, "row-20-new-value", docs["20"], "row 20's rewrite must be delivered")
}

// As above, but row 21 has a small inline CLOB, which Oracle emits as an extra
// LOB-only UPDATE of row 21.
func TestLOBValuesInlineInsertAndRewriteOtherCommittedRow(t *testing.T) {
	docs, _ := runLOBValuesTxnRows(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")),
		lobWriteEv(102, "tx", "row-20-new-value", 1),
		lobEv(103, "tx", sqlredo.OpLobTrim, lobValuesTrim(16)),
		lobEv(104, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = 'row-21-inline' where "ID" = '21' and "TAG" = 't';`),
	)
	assert.Equal(t, "row-21-inline", docs["21"])
	assert.Equal(t, "row-20-new-value", docs["20"])
}

// The tests below use redo rows captured from V$LOGMNR_CONTENTS on Oracle 23ai
// Free. A LOB is written in chunks of about 1 KB in no fixed order (for example
// offsets 1023, 1, 2045, 3067).

// lobRS returns an RS_ID in the form LogMiner reports it: sequence, block and
// record index as fixed-width hex.
func lobRS(seq, blk, rec int) string {
	return fmt.Sprintf("0x%06x.%08x.%04x", seq, blk, rec)
}

// lobAt sets the redo position of ev and returns it.
func lobAt(ev *sqlredo.RedoEvent, rs string, ssn int64) *sqlredo.RedoEvent {
	ev.RSID.Valid, ev.RSID.String = true, rs
	ev.SSN.Valid, ev.SSN.Int64 = true, ssn
	return ev
}

// lobWriteChunks returns the LOB_WRITE events that write value in chunks of
// 1022 characters, all at redo position rs. The second chunk comes first, as
// Oracle emits them.
func lobWriteChunks(value, rs string) []*sqlredo.RedoEvent {
	const chunk = 1022
	var evs []*sqlredo.RedoEvent
	for off := 0; off < len(value); off += chunk {
		evs = append(evs, lobAt(lobWriteEv(0, "tx", value[off:min(off+chunk, len(value))], off+1), rs, 0))
	}
	if len(evs) > 1 {
		evs[0], evs[1] = evs[1], evs[0]
	}
	return evs
}

// lobSeq flattens events and slices of events into one list, numbering their
// SCNs in order.
func lobSeq(parts ...any) []*sqlredo.RedoEvent {
	var all []*sqlredo.RedoEvent
	for _, p := range parts {
		switch v := p.(type) {
		case *sqlredo.RedoEvent:
			all = append(all, v)
		case []*sqlredo.RedoEvent:
			all = append(all, v...)
		}
	}
	for i, ev := range all {
		ev.SCN = uint64(100 + i)
	}
	return all
}

// lobValuesBig is a value that Oracle stores out of row.
var lobValuesBig = strings.Repeat("abcdefghij", 900)

const (
	lobValuesInsert = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`
	lobValuesNull   = `update "TESTDB"."T" set "DOC" = NULL where "ID" = '10' and "TAG" = 't';`
	lobValuesEmpty  = `update "TESTDB"."T" set "DOC" = EMPTY_CLOB() where "ID" = '10' and "TAG" = 't';`
)

func lobValuesInline(v string) string {
	return `update "TESTDB"."T" set "DOC" = '` + v + `' where "ID" = '10' and "TAG" = 't';`
}

// assertLOBDoc fails when the DOC column differs from want. It reports lengths
// and the first differing index, not the values.
func assertLOBDoc(t *testing.T, want, got any) {
	t.Helper()
	want, got = lobDoc(want), lobDoc(got)
	ws, wok := want.(string)
	gs, gok := got.(string)
	if !wok || !gok {
		if want != got {
			assert.Failf(t, "wrong DOC", "want %T %.40v, got %T %.40v", want, want, got, got)
		}
		return
	}
	if ws == gs {
		return
	}
	i := 0
	for i < len(ws) && i < len(gs) && ws[i] == gs[i] {
		i++
	}
	around := func(v string) string { return v[min(i, len(v)):min(i+20, len(v))] }
	assert.Failf(t, "wrong DOC", "want len=%d head=%.20q, got len=%d head=%.20q, first difference at index %d: want %q got %q", len(ws), ws, len(gs), gs, i, around(ws), around(gs))
}

// lobDoc normalises the DOC column of a message: an empty LOB is []byte{} or "".
func lobDoc(v any) any {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return v
}

func lobLocator() *sqlredo.RedoEvent {
	return lobEv(0, "tx", sqlredo.OpSelectLobLocator, lobValuesLocator)
}

// An inline UPDATE and an out-of-row write of DOC in the inserting
// transaction. The later one in redo order wins: RS_ID, then SSN.
func TestLOBValuesRedoPositionOrdering(t *testing.T) {
	early, late := lobRS(3, 0x11d09, 0x18c), lobRS(3, 0x11d1a, 0x0e0)
	tests := []struct {
		name                string
		writeRS, inlineRS   string
		writeSSN, inlineSSN int64
		want                string
	}{
		{name: "inline update before the write", writeRS: late, inlineRS: early, want: "out-of-row-value"},
		{name: "inline update after the write", writeRS: early, inlineRS: late, want: "inline-value"},
		{name: "same record, the write has the lower SSN", writeRS: early, inlineRS: early, writeSSN: 1, inlineSSN: 2, want: "inline-value"},
		{name: "same record, the write has the higher SSN", writeRS: early, inlineRS: early, writeSSN: 2, inlineSSN: 1, want: "out-of-row-value"},
		{name: "same record and SSN, the write counts as the later one", writeRS: early, inlineRS: early, want: "out-of-row-value"},
		{name: "log switch, inline update in the next log", writeRS: lobRS(0xff, 0xffff, 0x10), inlineRS: lobRS(0x100, 2, 0x10), want: "inline-value"},
		{name: "log switch, write in the next log", writeRS: lobRS(0x100, 2, 0x10), inlineRS: lobRS(0xff, 0xffff, 0x10), want: "out-of-row-value"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row := runLOBValuesTxn(t, lobSeq(
				lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert),
				lobLocator(),
				lobAt(lobWriteEv(0, "tx", "out-of-row-value", 1), test.writeRS, test.writeSSN),
				lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesInline("inline-value")), test.inlineRS, test.inlineSSN),
			)...)
			assertLOBDoc(t, test.want, row["DOC"])
		})
	}
}

// DBMS_LOB.WRITE(l, 2, 1, 'XX') on a new locator emits one LOB_WRITE at offset
// 1 and no LOB_TRIM. The patch is laid on the earlier value and does not
// replace it.
func TestLOBValuesPatchAtOffsetOne(t *testing.T) {
	small := lobValuesBig[:300]
	patch := func() []*sqlredo.RedoEvent {
		return []*sqlredo.RedoEvent{lobAt(lobLocator(), lobRS(3, 0x11e72, 0x10c), 0), lobAt(lobWriteEv(0, "tx", "XX", 1), lobRS(3, 0x11e73, 0x88), 0)}
	}
	tests := []struct {
		name   string
		events []*sqlredo.RedoEvent
		want   string
	}{
		{
			name: "insert large",
			events: lobSeq(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(lobValuesBig, lobRS(3, 0x11e48, 0x18c)), patch()),
			want: "XX" + lobValuesBig[2:],
		},
		{
			// BASICFILE out of row stores even a small value outside the row, so
			// the patch of a small value emits the same rows as that of a large one.
			name: "insert small, out of row (BASICFILE)",
			events: lobSeq(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(small, lobRS(3, 0x1239e, 0x190)), patch()),
			want: "XX" + small[2:],
		},
		{
			name: "committed row, update large",
			events: lobSeq(lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11e83, 0x5c)),
				lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(lobValuesBig))), patch()),
			want: "XX" + lobValuesBig[2:],
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row := runLOBValuesTxn(t, test.events...)
			assertLOBDoc(t, test.want, row["DOC"])
		})
	}
}

// A shorter rewrite whose first LOB_WRITE is not the one at offset 1 (here
// 1023, 1, 2045, ...), followed by LOB_TRIM(new length). The result must not
// depend on the chunk order, and no tail of the old value may remain.
func TestLOBValuesShorterRewriteFirstWriteNotAtOffsetOne(t *testing.T) {
	oldValue := strings.Repeat("A", 12000)
	newValue := strings.Repeat("B", 6000)
	row := runLOBValuesTxn(t, lobSeq(
		lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
		lobWriteChunks(oldValue, lobRS(3, 0x11d9c, 0x18c)),
		lobLocator(),
		lobWriteChunks(newValue, lobRS(3, 0x11dd2, 0x2c)),
		lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(newValue))),
	)...)
	assertLOBDoc(t, newValue, row["DOC"])
}

// An out-of-row write to a committed row, then an UPDATE that sets the column
// inline or to NULL. The later UPDATE wins.
func TestLOBValuesCommittedRowOutOfRowThenInlineOrNull(t *testing.T) {
	tests := []struct {
		name   string
		update string
		want   any
	}{
		{name: "small inline value", update: lobValuesInline("small-v1"), want: "small-v1"},
		{name: "NULL", update: lobValuesNull, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row := runLOBValuesTxn(t, lobSeq(
				lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11fa5, 0x5c)),
				lobAt(lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(lobValuesBig))), lobRS(3, 0x11fd7, 0x10), 0),
				lobAt(lobEv(0, "tx", sqlredo.OpUpdate, test.update), lobRS(3, 0x11fd8, 0x14c), 0),
			)...)
			assertLOBDoc(t, test.want, row["DOC"])
		})
	}
}

// SecureFile: INSERT, out-of-row value, then UPDATE ... SET DOC = EMPTY_CLOB()
// as a plain UPDATE row. The column holds an empty CLOB, which is not NULL.
func TestLOBValuesOutOfRowThenEmptyClobUpdate(t *testing.T) {
	row := runLOBValuesTxn(t, lobSeq(
		lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
		lobWriteChunks(lobValuesBig, lobRS(3, 0x11f47, 0x18c)),
		lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesEmpty), lobRS(3, 0x11f70, 0x4c), 0),
	)...)
	assertLOBDoc(t, "", row["DOC"])
}

// BASICFILE out of row: UPDATE ... SET DOC = EMPTY_CLOB() has no UPDATE row.
// Oracle emits a new locator and LOB_TRIM(0) after the earlier value.
func TestLOBValuesOutOfRowThenTrimToZero(t *testing.T) {
	row := runLOBValuesTxn(t, lobSeq(
		lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
		lobWriteChunks(lobValuesBig, lobRS(3, 0x12108, 0x108)),
		lobLocator(), lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(0)),
	)...)
	assertLOBDoc(t, "", row["DOC"])
}

// DBMS_LOB.TRIM(l, 100) on a value written earlier in the transaction: a new
// locator and LOB_TRIM(100), with no LOB_WRITE. The value is cut to 100
// characters.
func TestLOBValuesOutOfRowThenTrimShorter(t *testing.T) {
	row := runLOBValuesTxn(t, lobSeq(
		lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
		lobWriteChunks(lobValuesBig, lobRS(3, 0x11ebd, 0x18c)),
		lobLocator(), lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(100)),
	)...)
	assertLOBDoc(t, lobValuesBig[:100], row["DOC"])
}

// DBMS_LOB.WRITEAPPEND and a write at a later offset both emit a new locator
// and one LOB_WRITE at the offset, with no LOB_TRIM. The earlier value is kept.
func TestLOBValuesWriteAtLaterOffsetKeepsValue(t *testing.T) {
	tests := []struct {
		name   string
		offset int
		data   string
		want   string
	}{
		{name: "append at the end", offset: len(lobValuesBig) + 1, data: "ZZZZZ", want: lobValuesBig + "ZZZZZ"},
		{name: "patch at offset 11", offset: 11, data: "XX", want: lobValuesBig[:10] + "XX" + lobValuesBig[12:]},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row := runLOBValuesTxn(t, lobSeq(
				lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(lobValuesBig, lobRS(3, 0x11eeb, 0x18c)),
				lobLocator(), lobAt(lobWriteEv(0, "tx", test.data, test.offset), lobRS(3, 0x11f13, 0x1d8), 0),
			)...)
			assertLOBDoc(t, test.want, row["DOC"])
		})
	}
}

const lobValuesTagUpdate = `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '10' and "TAG" = 't';`

// A committed row's CLOB is written out of row, then set inline, then another
// column of the row is updated. The UPDATE of the other column must not carry
// the earlier large value.
func TestLOBValuesCommittedRowLargeThenSmallThenOtherColumn(t *testing.T) {
	large := func() []any {
		return []any{
			lobAt(lobLocator(), lobRS(3, 0x11fa5, 0x5c), 0),
			lobWriteChunks(lobValuesBig, lobRS(3, 0x11fa5, 0x5c)),
			lobAt(lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(len(lobValuesBig))), lobRS(3, 0x11fd7, 0x10), 0),
		}
	}
	small := func() *sqlredo.RedoEvent {
		return lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesInline("small-v1")), lobRS(3, 0x11fd8, 0x14c), 0)
	}
	tag := func() *sqlredo.RedoEvent {
		return lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesTagUpdate), lobRS(3, 0x11fd9, 0x20), 0)
	}
	tests := []struct {
		name   string
		events []any
		want   any
	}{
		{name: "large, small, tag", events: append(large(), small(), tag()), want: "small-v1"},
		{name: "large, tag, small", events: append(large(), tag(), small()), want: "small-v1"},
		{name: "large, tag", events: append(large(), tag()), want: lobValuesBig},
		{name: "large, null, tag", events: append(large(), lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesNull), lobRS(3, 0x11fd8, 0x14c), 0), tag()), want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			docs, _ := runLOBValuesTxnRows(t, lobSeq(test.events...)...)
			assertLOBDoc(t, test.want, docs["10"])
		})
	}
}

// The same, in a transaction that also inserts the row.
func TestLOBValuesInsertLargeThenSmallThenOtherColumn(t *testing.T) {
	docs, _ := runLOBValuesTxnRows(t, lobSeq(
		lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert), lobLocator(),
		lobWriteChunks(lobValuesBig, lobRS(3, 0x11f47, 0x18c)),
		lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesInline("small-v1")), lobRS(3, 0x11f70, 0x4c), 0),
		lobAt(lobEv(0, "tx", sqlredo.OpUpdate, lobValuesTagUpdate), lobRS(3, 0x11f71, 0x20), 0),
	)...)
	assertLOBDoc(t, "small-v1", docs["10"])
}

// Oracle logs a savepoint rollback of a LOB write as a LOB-only UPDATE that
// sets EMPTY_CLOB() and carries no key values (ROWID is not mined). It must
// not blank the CLOB of the rows INSERTed in the transaction.
func TestLOBValuesRolledBackWriteDoesNotBlankInsertedRows(t *testing.T) {
	docs, _ := runLOBValuesTxnRows(t,
		lobEv(100, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
		lobEv(101, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("21")),
		lobWriteEv(102, "tx", "row-21-value", 1),
		lobEv(103, "tx", sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('22','t',EMPTY_CLOB());`),
		lobEv(104, "tx", sqlredo.OpSelectLobLocator, lobValuesLocatorFor("22")),
		lobWriteEv(105, "tx", "row-22-value", 1),
		lobEv(106, "tx", sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = EMPTY_CLOB();`),
	)
	assert.Equal(t, "row-21-value", docs["21"])
	assert.Equal(t, "row-22-value", docs["22"])
}

// lobValuesLocatorTag is the SELECT_LOB_LOCATOR of row id with the given TAG in
// its WHERE clause.
func lobValuesLocatorTag(id, tag string) string {
	return strings.Replace(lobValuesLocatorFor(id), `"TAG" = 't'`, `"TAG" = '`+tag+`'`, 1)
}

// lobClock hands out strictly increasing redo positions.
type lobClock struct {
	n int
	// date adds the DATE predicate of a table with a CREATED column to locators.
	date bool
}

func (c *lobClock) rs() string {
	c.n++
	return lobRS(3, 0x12000+c.n, 0x10)
}

// at sets the next redo position on ev.
func (c *lobClock) at(ev *sqlredo.RedoEvent) *sqlredo.RedoEvent { return lobAt(ev, c.rs(), 0) }

// locator is a SELECT_LOB_LOCATOR of row 10 with the given TAG.
func (c *lobClock) locator(tag string) *sqlredo.RedoEvent {
	loc := lobValuesLocatorTag("10", tag)
	if c.date {
		loc = strings.Replace(loc, " for update;", " and "+lobValuesDatePred+" for update;", 1)
	}
	return c.at(lobEv(0, "tx", sqlredo.OpSelectLobLocator, loc))
}

func (c *lobClock) write(data string, offset int) *sqlredo.RedoEvent {
	return c.at(lobWriteEv(0, "tx", data, offset))
}

func (c *lobClock) trim(n int) *sqlredo.RedoEvent {
	return c.at(lobEv(0, "tx", sqlredo.OpLobTrim, lobValuesTrim(n)))
}

func (c *lobClock) update(redo string) *sqlredo.RedoEvent {
	return c.at(lobEv(0, "tx", sqlredo.OpUpdate, redo))
}

const (
	lobValuesOldHead = "AAAAAAAAAAAAAAAAAAAA" // old value, first fragment (offset 1)
	lobValuesOldTail = "aaaaaaaaaaaaaaaaaaaa" // old value, second fragment (offset 21)
	lobValuesOld     = lobValuesOldHead + lobValuesOldTail
	lobValuesShorter = "BBBBBBBBBBBBBBBBBBBBBBBBB" // 25 chars, shorter than the old value
)

// oldValue is the first value of row 10 as two fragments, with a
// LOB_TRIM for a committed row (it was locked as an existing LOB) and none for
// an inserted one.
func (c *lobClock) oldValue(inserted bool) []any {
	var evs []any
	if inserted {
		ins := lobValuesInsert
		if c.date {
			ins = lobValuesInsertDate
		}
		evs = append(evs, c.at(lobEv(0, "tx", sqlredo.OpInsert, ins)))
	}
	evs = append(evs, c.locator("t"), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21))
	if !inserted {
		evs = append(evs, c.trim(len(lobValuesOld)))
	}
	return evs
}

// A large value, then UPDATE ... SET DOC = NULL, then a shorter large value,
// all in one transaction. The shorter value is a new LOB: a keyed
// EMPTY_CLOB() UPDATE, a locator and LOB_WRITEs from offset 1, and no LOB_TRIM.
// The tail of the first value (written at offset 21) must not survive.
func TestLOBValuesLargeNullShorter(t *testing.T) {
	for _, test := range []struct {
		name     string
		inserted bool
	}{
		{name: "committed row", inserted: false},
		{name: "inserted row", inserted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			parts := c.oldValue(test.inserted)
			parts = append(parts,
				c.update(lobValuesNull),
				c.update(lobValuesEmpty),
				c.locator("t"),
				c.write(lobValuesShorter, 1),
			)
			docs, _ := runLOBValuesTxnRows(t, lobSeq(parts...)...)
			assertLOBDoc(t, lobValuesShorter, docs["10"])
		})
	}
}

// A large value, UPDATE of TAG, then a second operation on the LOB whose
// SELECT_LOB_LOCATOR carries the new TAG ("t2"). The two locators are one row,
// so the second operation must apply to the value written under the old TAG.
func TestLOBValuesTagChange(t *testing.T) {
	tests := []struct {
		name string
		// op returns the events of the second operation.
		op   func(c *lobClock) []any
		want string
	}{
		{
			name: "trim",
			op:   func(c *lobClock) []any { return []any{c.locator("t2"), c.trim(10)} },
			want: lobValuesOld[:10],
		},
		{
			// WRITEAPPEND: one LOB_WRITE past the end, no LOB_TRIM.
			name: "writeappend",
			op:   func(c *lobClock) []any { return []any{c.locator("t2"), c.write("ZZZZZ", len(lobValuesOld)+1)} },
			want: lobValuesOld + "ZZZZZ",
		},
		{
			// A rewrite from offset 1 and LOB_TRIM(new length).
			name: "shorter rewrite",
			op: func(c *lobClock) []any {
				return []any{c.locator("t2"), c.write(lobValuesShorter, 1), c.trim(len(lobValuesShorter))}
			},
			want: lobValuesShorter,
		},
	}
	for _, test := range tests {
		for _, inserted := range []bool{true, false} {
			name := test.name + "/committed row"
			if inserted {
				name = test.name + "/inserted row"
			}
			t.Run(name, func(t *testing.T) {
				c := &lobClock{}
				parts := c.oldValue(inserted)
				parts = append(parts, c.update(lobValuesTagUpdate))
				parts = append(parts, test.op(c)...)
				docs, _ := runLOBValuesTxnRows(t, lobSeq(parts...)...)
				assertLOBDoc(t, test.want, docs["10"])
			})
		}
	}
}

// ---- Review 2 ----

const (
	lobValuesDatePred   = `"CREATED" = TO_DATE('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')`
	lobValuesInsertDate = `insert into "TESTDB"."T"("ID","TAG","DOC","CREATED") values ('10','t',EMPTY_CLOB(),TO_DATE('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'));`
)

// lobValuesKeyed is an UPDATE of row 10 setting set, keyed by the given TAG.
func lobValuesKeyed(set, tag string) string {
	return `update "TESTDB"."T" set ` + set + ` where "ID" = '10' and "TAG" = '` + tag + `';`
}

// lobValuesRowMsgs commits events and returns the messages of row 10 in
// delivery order, as operation and DOC (hasDoc false when the message carries
// no DOC key).
type lobValuesMsg struct {
	op     string
	doc    any
	hasDoc bool
}

func lobValuesRowMsgs(t *testing.T, events ...*sqlredo.RedoEvent) []lobValuesMsg {
	t.Helper()
	var out []lobValuesMsg
	for _, m := range publishLOBValuesTxn(t, events...) {
		data, ok := m.Data.(map[string]any)
		require.True(t, ok)
		if fmt.Sprint(data["ID"]) != "10" {
			continue
		}
		doc, has := data["DOC"]
		out = append(out, lobValuesMsg{m.Operation.String(), lobDoc(doc), has})
	}
	return out
}

// assertLOBFinal asserts that the last DOC delivered is want and that no
// message after the first one carrying want has a different DOC.
func assertLOBFinal(t *testing.T, want string, msgs []lobValuesMsg) {
	t.Helper()
	var last *lobValuesMsg
	for i := range msgs {
		if msgs[i].hasDoc {
			last = &msgs[i]
		}
	}
	require.NotNil(t, last, "no message carried DOC: %v", msgs)
	assertLOBDoc(t, want, last.doc)
	seen := false
	for i, m := range msgs {
		if !m.hasDoc {
			continue
		}
		if s, ok := m.doc.(string); ok && s == want {
			seen = true
			continue
		}
		if seen {
			assert.Failf(t, "stale DOC after the final value", "message %d (%s) carries a different DOC after the final value was delivered", i, m.op)
		}
	}
	assert.True(t, seen, "the final value was never delivered")
}

// Scenario A: insert large; UPDATE tag; UPDATE doc = NULL; UPDATE doc = 7000
// chars. The redo after the tag change is keyed by the new TAG. The final
// value must not be followed by an update delivering an empty CLOB.
func TestLOBValuesReview2TrailingNullUpdateAfterTagChange(t *testing.T) {
	final := strings.Repeat("S", 7000)
	c := &lobClock{}
	parts := c.oldValue(true)
	parts = append(parts,
		c.update(lobValuesTagUpdate),
		c.update(lobValuesKeyed(`"DOC" = NULL`, "t2")),
		c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "t2")),
		c.locator("t2"),
		c.write(final[:3500], 1),
		c.write(final[3500:], 3501),
	)
	assertLOBFinal(t, final, lobValuesRowMsgs(t, lobSeq(parts...)...))
}

// Scenario B: insert large; ONE UPDATE sets doc to a small value and changes
// the tag; a later UPDATE rewrites doc to a large value. The last DOC is the
// large one.
func TestLOBValuesReview2CombinedUpdateThenRewrite(t *testing.T) {
	small := strings.Repeat("m", 200)
	final := strings.Repeat("S", 7000)
	c := &lobClock{}
	parts := c.oldValue(true)
	parts = append(parts,
		c.update(lobValuesKeyed(`"DOC" = '`+small+`', "TAG" = 'm'`, "t")),
		c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "m")),
		c.locator("m"),
		c.write(final[:3500], 1),
		c.write(final[3500:], 3501),
	)
	assertLOBFinal(t, final, lobValuesRowMsgs(t, lobSeq(parts...)...))
}

// A table with a DATE column: the INSERT lists it and the UPDATE's WHERE
// includes it as TO_DATE(...). The locators key on ID and TAG only (and carry
// the same predicate in their WHERE).
func TestLOBValuesReview2TagChangeWithDateColumn(t *testing.T) {
	tagUpdate := `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '10' and "TAG" = 't' and ` + lobValuesDatePred + `;`
	tests := []struct {
		name string
		op   func(c *lobClock) []any
		want string
	}{
		{
			name: "trim",
			op:   func(c *lobClock) []any { return []any{c.locator("t2"), c.trim(10)} },
			want: lobValuesOld[:10],
		},
		{
			name: "writeappend",
			op:   func(c *lobClock) []any { return []any{c.locator("t2"), c.write("ZZZZZ", len(lobValuesOld)+1)} },
			want: lobValuesOld + "ZZZZZ",
		},
	}
	for _, test := range tests {
		for _, inserted := range []bool{true, false} {
			name := test.name + "/committed row"
			if inserted {
				name = test.name + "/inserted row"
			}
			t.Run(name, func(t *testing.T) {
				c := &lobClock{date: true}
				parts := c.oldValue(inserted)
				parts = append(parts, c.update(tagUpdate))
				parts = append(parts, test.op(c)...)
				msgs := lobValuesRowMsgs(t, lobSeq(parts...)...)
				assertLOBFinal(t, test.want, msgs)
				if inserted {
					require.NotEmpty(t, msgs)
					assert.Equal(t, "insert", msgs[0].op)
					assertLOBDoc(t, test.want, msgs[0].doc)
				}
			})
		}
	}
}

// The TAG goes t -> t2 -> t again between two rewrites. The second rewrite is
// the last write, and must be delivered.
func TestLOBValuesReview2TagFlipsBack(t *testing.T) {
	rewrite1 := strings.Repeat("B", 25)
	rewrite2 := strings.Repeat("C", 35)
	for _, inserted := range []bool{true, false} {
		name := "committed row"
		if inserted {
			name = "inserted row"
		}
		t.Run(name, func(t *testing.T) {
			c := &lobClock{}
			parts := c.oldValue(inserted)
			parts = append(parts,
				c.update(lobValuesTagUpdate),
				c.locator("t2"), c.write(rewrite1, 1), c.trim(len(rewrite1)),
				c.update(lobValuesKeyed(`"TAG" = 't'`, "t2")),
				c.locator("t"), c.write(rewrite2, 1), c.trim(len(rewrite2)),
			)
			assertLOBFinal(t, rewrite2, lobValuesRowMsgs(t, lobSeq(parts...)...))
		})
	}
}

// ---- Review 3 ----

const (
	lobValuesInsertNullTag = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10',NULL,EMPTY_CLOB());`
	lobValuesNullToTagA    = `update "TESTDB"."T" set "TAG" = 'a' where "ID" = '10' and "TAG" IS NULL;`
	lobValuesTagToNull     = `update "TESTDB"."T" set "TAG" = NULL where "ID" = '10' and "TAG" = 't';`
	lobValuesTagTToA       = `update "TESTDB"."T" set "TAG" = 'a' where "ID" = '10' and "TAG" = 't';`
	lobValuesTagAToT       = `update "TESTDB"."T" set "TAG" = 't' where "ID" = '10' and "TAG" = 'a';`
)

// locatorNull is a SELECT_LOB_LOCATOR of row 10 whose TAG is NULL. Oracle
// renders the NULL column as "TAG" IS NULL, which a locator parser that reads
// only "COL" = 'value' pairs does not capture.
func (c *lobClock) locatorNull() *sqlredo.RedoEvent {
	loc := strings.Replace(lobValuesLocatorFor("10"), `"TAG" = 't'`, `"TAG" IS NULL`, 1)
	return c.at(lobEv(0, "tx", sqlredo.OpSelectLobLocator, loc))
}

// A locator column goes to or from NULL between two operations on the LOB. The
// locators before and after name different column sets ({ID} and {ID, TAG}) but
// belong to one row.
func TestLOBValuesReview3NullTagChange(t *testing.T) {
	tests := []struct {
		name   string
		events func(c *lobClock) []any
		want   string
	}{
		{
			name: "inserted row, NULL to a tag, then trim",
			events: func(c *lobClock) []any {
				return []any{
					c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsertNullTag)),
					c.locatorNull(), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21),
					c.update(lobValuesNullToTagA),
					c.locator("a"), c.trim(10),
				}
			},
			want: lobValuesOld[:10],
		},
		{
			name: "inserted row, a tag to NULL, then writeappend",
			events: func(c *lobClock) []any {
				return append(c.oldValue(true),
					c.update(lobValuesTagToNull),
					c.locatorNull(), c.write("ZZZZZ", len(lobValuesOld)+1),
				)
			},
			want: lobValuesOld + "ZZZZZ",
		},
		{
			name: "committed row with a NULL tag, NULL to a tag, then trim",
			events: func(c *lobClock) []any {
				return []any{
					c.locatorNull(), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21), c.trim(len(lobValuesOld)),
					c.update(lobValuesNullToTagA),
					c.locator("a"), c.trim(10),
				}
			},
			want: lobValuesOld[:10],
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			assertLOBFinal(t, test.want, lobValuesRowMsgs(t, lobSeq(test.events(c)...)...))
		})
	}
}

// DBMS_LOB.TRIM(l, N) on a value that an earlier inline UPDATE of the
// transaction set: the redo is a locator and LOB_TRIM(N) with no LOB_WRITE. The
// value lives in the UPDATE, so the trim must apply to it.
func TestLOBValuesReview3TrimOfInlineValue(t *testing.T) {
	inline := "0123456789abcdefghijABCDEFGHIJ" // 30 chars
	tests := []struct {
		name   string
		events func(c *lobClock) []any
	}{
		{
			name: "inserted row, out-of-row value then inline value",
			events: func(c *lobClock) []any {
				return append(c.oldValue(true), c.update(lobValuesKeyed(`"DOC" = '`+inline+`'`, "t")), c.locator("t"), c.trim(10))
			},
		},
		{
			name: "committed row, out-of-row value then inline value",
			events: func(c *lobClock) []any {
				return append(c.oldValue(false), c.update(lobValuesKeyed(`"DOC" = '`+inline+`'`, "t")), c.locator("t"), c.trim(10))
			},
		},
		{
			name: "inserted row, inline value only",
			events: func(c *lobClock) []any {
				return []any{
					c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)),
					c.update(lobValuesKeyed(`"DOC" = '`+inline+`'`, "t")),
					c.locator("t"), c.trim(10),
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			assertLOBFinal(t, inline[:10], lobValuesRowMsgs(t, lobSeq(test.events(c)...)...))
		})
	}
}

// INSERT small; UPDATE TAG 'a'; an inline LOB-only UPDATE under TAG 'a' (the
// intermediate identity); UPDATE TAG back to 't'; a last inline UPDATE under 't'.
// No LOB_WRITE rows are involved. The last value must be the one delivered
// last: the intermediate UPDATE must not be published after the INSERT that
// holds the later value.
func TestLOBValuesReview3IntermediateIdentityInline(t *testing.T) {
	final := "ffffffffff" // 10 chars
	tests := []struct {
		name         string
		intermediate string
	}{
		{name: "inline value in the middle", intermediate: `'` + strings.Repeat("m", 20) + `'`},
		{name: "EMPTY_CLOB() in the middle", intermediate: `EMPTY_CLOB()`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			msgs := lobValuesRowMsgs(t, lobSeq(
				c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)),
				c.update(lobValuesKeyed(`"DOC" = '`+strings.Repeat("s", 30)+`'`, "t")),
				c.update(lobValuesTagTToA),
				c.update(lobValuesKeyed(`"DOC" = `+test.intermediate, "a")),
				c.update(lobValuesTagAToT),
				c.update(lobValuesKeyed(`"DOC" = '`+final+`'`, "t")),
			)...)
			assertLOBFinal(t, final, msgs)
		})
	}
}

// ---- Review 4 ----

// lobNullCols is the number of nullable columns N1..N4 of the many-rows tests.
const lobNullCols = 4

// lobNullSet reports which of N1..N4 row i sets to 'x': bit k-1 of i is Nk.
// Rows 1..10 therefore all have a different pattern.
func lobNullSet(i int) [lobNullCols]bool {
	var set [lobNullCols]bool
	for k := range set {
		set[k] = i&(1<<k) != 0
	}
	return set
}

// lobNullInsert is the INSERT of row i with an empty CLOB. A NULL column is a
// NULL value of the INSERT.
func lobNullInsert(i int) string {
	vals := make([]string, lobNullCols)
	for k, set := range lobNullSet(i) {
		vals[k] = "NULL"
		if set {
			vals[k] = "'x'"
		}
	}
	return fmt.Sprintf(`insert into "TESTDB"."T"("ID","TAG","N1","N2","N3","N4","DOC") values ('%d','t',%s,EMPTY_CLOB());`, i, strings.Join(vals, ","))
}

// lobNullWhere is the WHERE clause of row i with the given TAG: a NULL column
// reads "NK" IS NULL.
func lobNullWhere(i int, tag string) string {
	preds := []string{fmt.Sprintf(`"ID" = '%d'`, i), fmt.Sprintf(`"TAG" = '%s'`, tag)}
	for k, set := range lobNullSet(i) {
		if set {
			preds = append(preds, fmt.Sprintf(`"N%d" = 'x'`, k+1))
		} else {
			preds = append(preds, fmt.Sprintf(`"N%d" IS NULL`, k+1))
		}
	}
	return strings.Join(preds, " and ")
}

// lobNullLocator is the SELECT_LOB_LOCATOR of row i with the given TAG.
func lobNullLocator(i int, tag string) string {
	return strings.Replace(lobValuesLocator, `"ID" = '10' and "TAG" = 't'`, lobNullWhere(i, tag), 1)
}

func (c *lobClock) nullInsert(i int) *sqlredo.RedoEvent {
	return c.at(lobEv(0, "tx", sqlredo.OpInsert, lobNullInsert(i)))
}

func (c *lobClock) nullLocator(i int, tag string) *sqlredo.RedoEvent {
	return c.at(lobEv(0, "tx", sqlredo.OpSelectLobLocator, lobNullLocator(i, tag)))
}

// nullTagUpdate changes the TAG of row i from t to t2.
func (c *lobClock) nullTagUpdate(i int) *sqlredo.RedoEvent {
	return c.update(fmt.Sprintf(`update "TESTDB"."T" set "TAG" = 't2' where %s;`, lobNullWhere(i, "t")))
}

func (c *lobClock) nullDelete(i int) *sqlredo.RedoEvent {
	return c.at(lobEv(0, "tx", sqlredo.OpDelete, fmt.Sprintf(`delete from "TESTDB"."T" where %s;`, lobNullWhere(i, "t"))))
}

// lobNullValue is the 20000 character CLOB of row i.
func lobNullValue(i int) string {
	return strings.Repeat(string(rune('a'+i)), 20000)
}

// lobNullInserts inserts rows 1..10, each with a 20000 character CLOB written
// by one LOB_WRITE (odd rows) or two (even rows).
func lobNullInserts(c *lobClock) []any {
	var parts []any
	for i := 1; i <= 10; i++ {
		v := lobNullValue(i)
		parts = append(parts, c.nullInsert(i), c.nullLocator(i, "t"))
		if i%2 == 1 {
			parts = append(parts, c.write(v, 1))
			continue
		}
		parts = append(parts, c.write(v[:10000], 1), c.write(v[10000:], 10001))
	}
	return parts
}

// lobValuesAllMsgs commits events and returns the messages of every row in
// delivery order, by row ID.
func lobValuesAllMsgs(t *testing.T, events ...*sqlredo.RedoEvent) map[string][]lobValuesMsg {
	t.Helper()
	out := map[string][]lobValuesMsg{}
	for _, m := range publishLOBValuesTxn(t, events...) {
		data, ok := m.Data.(map[string]any)
		require.True(t, ok)
		id := fmt.Sprint(data["ID"])
		doc, has := data["DOC"]
		out[id] = append(out[id], lobValuesMsg{m.Operation.String(), lobDoc(doc), has})
	}
	return out
}

// lastLOBDoc returns the last DOC a row's messages carry.
func lastLOBDoc(msgs []lobValuesMsg) (doc any, found bool) {
	for _, m := range msgs {
		if m.hasDoc {
			doc, found = m.doc, true
		}
	}
	return doc, found
}

// One transaction inserts ten rows with a 20000 character CLOB and a different
// NULL pattern over N1..N4. A locator does not capture a column that reads IS
// NULL, so every pattern gives the locator its own set of columns. Each row must
// keep its own value.
func TestLOBValuesReview4ManyNullPatterns(t *testing.T) {
	c := &lobClock{}
	msgs := lobValuesAllMsgs(t, lobSeq(lobNullInserts(c)...)...)
	for i := 1; i <= 10; i++ {
		id := strconv.Itoa(i)
		t.Run("row "+id, func(t *testing.T) {
			rowMsgs := msgs[id]
			require.NotEmpty(t, rowMsgs, "row %d was not delivered", i)
			doc, found := lastLOBDoc(rowMsgs)
			require.True(t, found, "row %d carries no DOC: %v", i, rowMsgs)
			assertLOBDoc(t, lobNullValue(i), doc)
			assertLOBFinal(t, lobNullValue(i), rowMsgs)
		})
	}
}

// As above, then every row's TAG is updated and its CLOB trimmed through a
// locator that carries the new TAG.
func TestLOBValuesReview4ManyNullPatternsThenTagAndTrim(t *testing.T) {
	c := &lobClock{}
	parts := lobNullInserts(c)
	trimTo := func(i int) int { return 100 + i }
	for i := 1; i <= 10; i++ {
		parts = append(parts, c.nullTagUpdate(i), c.nullLocator(i, "t2"), c.trim(trimTo(i)))
	}
	msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)
	for i := 1; i <= 10; i++ {
		id := strconv.Itoa(i)
		t.Run("row "+id, func(t *testing.T) {
			require.NotEmpty(t, msgs[id], "row %d was not delivered", i)
			assertLOBFinal(t, lobNullValue(i)[:trimTo(i)], msgs[id])
		})
	}
}

// As above, then rows 9 and 10 are deleted. Rows 1..8 deliver their full value.
// Rows 9 and 10 end with the DELETE, with no LOB event after it.
func TestLOBValuesReview4ManyNullPatternsInsertThenDelete(t *testing.T) {
	c := &lobClock{}
	parts := lobNullInserts(c)
	parts = append(parts, c.nullDelete(9), c.nullDelete(10))
	msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)
	for i := 1; i <= 10; i++ {
		id := strconv.Itoa(i)
		t.Run("row "+id, func(t *testing.T) {
			rowMsgs := msgs[id]
			require.NotEmpty(t, rowMsgs, "row %d was not delivered", i)
			if i <= 8 {
				assertLOBFinal(t, lobNullValue(i), rowMsgs)
				return
			}
			assert.Equal(t, "delete", rowMsgs[len(rowMsgs)-1].op, "row %d must end with its DELETE: %v", i, rowMsgs)
			for _, m := range rowMsgs[:len(rowMsgs)-1] {
				assert.NotEqual(t, "delete", m.op, "row %d: DELETE delivered more than once: %v", i, rowMsgs)
			}
		})
	}
}

// ---- Review 5 ----

const (
	lobValuesInsert99 = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('99','p','small99');`
	lobValuesDelete10 = `delete from "TESTDB"."T" where "ID" = '10' and "TAG" = 't';`
)

// A committed row's CLOB is rewritten in a transaction, with and without an
// unrelated INSERT into the same table (row 99) as its first event. The INSERT
// must not change which row the UPDATEs and locators belong to.
func TestLOBValuesReview5CommittedRowNextToInsert(t *testing.T) {
	inline := "0123456789abcdefghijABCDEFGHIJ" // 30 chars
	shapes := []struct {
		name   string
		want   string
		events func(c *lobClock) []any
	}{
		{
			// large, NULL, shorter large (new LOB, no LOB_TRIM), then another column
			name: "large then null then shorter large then tag",
			want: lobValuesShorter,
			events: func(c *lobClock) []any {
				parts := c.oldValue(false)
				return append(parts,
					c.update(lobValuesKeyed(`"DOC" = NULL`, "t")),
					c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "t")),
					c.locator("t"), c.write(lobValuesShorter, 1),
					c.update(lobValuesTagUpdate),
				)
			},
		},
		{
			// large, inline value, trim, tag change, trim under the new tag
			name: "large then small then trim then tag then trim",
			want: inline[:5],
			events: func(c *lobClock) []any {
				parts := c.oldValue(false)
				return append(parts,
					c.update(lobValuesKeyed(`"DOC" = '`+inline+`'`, "t")),
					c.locator("t"), c.trim(20),
					c.update(lobValuesTagUpdate),
					c.locator("t2"), c.trim(5),
				)
			},
		},
	}
	for _, shape := range shapes {
		for _, withInsert := range []bool{false, true} {
			name := shape.name + ", no insert"
			if withInsert {
				name = shape.name + ", with insert"
			}
			t.Run(name, func(t *testing.T) {
				c := &lobClock{}
				var parts []any
				if withInsert {
					parts = append(parts, c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert99)))
				}
				parts = append(parts, shape.events(c)...)
				msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)
				assertLOBFinal(t, shape.want, msgs["10"])
				if !withInsert {
					return
				}
				require.NotEmpty(t, msgs["99"])
				assert.Equal(t, "insert", msgs["99"][0].op)
				for _, m := range msgs["99"] {
					if m.hasDoc {
						assertLOBDoc(t, "small99", m.doc)
					}
				}
			})
		}
	}
}

// A row is inserted with a large CLOB, deleted, and inserted again under the
// same id with a shorter CLOB, all in one transaction. The last DOC delivered
// for the id is the shorter value, with no stale tail of the deleted row.
func TestLOBValuesReview5DeleteThenReinsert(t *testing.T) {
	c := &lobClock{}
	parts := c.oldValue(true)
	parts = append(parts,
		c.at(lobEv(0, "tx", sqlredo.OpDelete, lobValuesDelete10)),
		c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)),
		c.locator("t"), c.write(lobValuesShorter, 1),
	)
	msgs := lobValuesRowMsgs(t, lobSeq(parts...)...)
	var ops []string
	for _, m := range msgs {
		ops = append(ops, m.op)
	}
	assert.Equal(t, []string{"insert", "delete", "insert"}, ops)
	last := msgs[len(msgs)-1]
	require.True(t, last.hasDoc)
	assertLOBDoc(t, lobValuesShorter, last.doc)
	assertLOBFinal(t, lobValuesShorter, msgs)
}

// ---- Review 6 ----

const (
	lobValuesMoveKey = `update "TESTDB"."T" set "ID" = '11' where "ID" = '10' and "TAG" = 't';`
)

// lobValuesWriteAll writes value as LOB_WRITEs of at most 1022 characters, the
// way Oracle chunks a large value.
func lobValuesWriteAll(c *lobClock, value string) []any {
	var evs []any
	for off := 0; off < len(value); off += 1022 {
		evs = append(evs, c.write(value[off:min(off+1022, len(value))], off+1))
	}
	return evs
}

// lobValuesInserts returns the DOC of every INSERT delivered, in order.
func lobValuesInserts(msgs []lobValuesMsg) []any {
	var docs []any
	for _, m := range msgs {
		if m.op == "insert" {
			docs = append(docs, m.doc)
		}
	}
	return docs
}

// A key is moved away and reused in one transaction: row A (id 10) has its id
// updated to 11 and row B is inserted under id 10. Each row keeps its own CLOB.
// The key-change UPDATE carries no CLOB of an inserted row, so A's value is
// that of its INSERT; the value of a committed row that was rewritten is that
// of its UPDATE.
func TestLOBValuesReview6KeyMovedThenReused(t *testing.T) {
	valueA := strings.Repeat("A123456789", 2000)
	for _, bLen := range []struct {
		name string
		n    int
	}{{"large B", 15000}, {"small B", 50}} {
		valueB := strings.Repeat("b123456789", 1500)[:bLen.n]

		t.Run("inserted A, "+bLen.name, func(t *testing.T) {
			c := &lobClock{}
			parts := []any{c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)), c.locator("t")}
			parts = append(parts, lobValuesWriteAll(c, valueA)...)
			parts = append(parts, c.update(lobValuesMoveKey), c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)), c.locator("t"))
			parts = append(parts, lobValuesWriteAll(c, valueB)...)
			msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)

			inserts := lobValuesInserts(msgs["10"])
			require.Len(t, inserts, 2, "%v", msgs["10"])
			assertLOBDoc(t, valueA, inserts[0])
			assertLOBDoc(t, valueB, inserts[1])
			assertLOBFinal(t, valueB, msgs["10"][1:])
			require.NotEmpty(t, msgs["11"], "the key-change UPDATE was not delivered")
			for _, m := range msgs["11"] {
				if m.hasDoc {
					assertLOBDoc(t, valueA, m.doc)
				}
			}
		})

		t.Run("committed A rewritten, "+bLen.name, func(t *testing.T) {
			c := &lobClock{}
			var parts []any
			// A's CLOB is rewritten: a keyed EMPTY_CLOB(), a locator, the new value.
			parts = append(parts, c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "t")), c.locator("t"))
			parts = append(parts, lobValuesWriteAll(c, valueA)...)
			parts = append(parts, c.update(lobValuesMoveKey), c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)), c.locator("t"))
			parts = append(parts, lobValuesWriteAll(c, valueB)...)
			msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)

			inserts := lobValuesInserts(msgs["10"])
			require.Len(t, inserts, 1, "%v", msgs["10"])
			assertLOBDoc(t, valueB, inserts[0])
			assertLOBFinal(t, valueB, msgs["10"][len(msgs["10"])-1:])
			a, found := lastLOBDoc(msgs["11"])
			require.True(t, found, "A's new value was never delivered: %v", msgs)
			assertLOBDoc(t, valueA, a)
		})
	}

	// The key is reused twice: A moves to 11, B takes id 10 and moves to 12, C takes id 10.
	t.Run("key reused twice", func(t *testing.T) {
		valueB, valueC := strings.Repeat("b123456789", 1500), strings.Repeat("c123456789", 1200)
		c := &lobClock{}
		ins := func(value string) []any {
			parts := []any{c.at(lobEv(0, "tx", sqlredo.OpInsert, lobValuesInsert)), c.locator("t")}
			return append(parts, lobValuesWriteAll(c, value)...)
		}
		var parts []any
		parts = append(parts, ins(valueA)...)
		parts = append(parts, c.update(lobValuesMoveKey))
		parts = append(parts, ins(valueB)...)
		parts = append(parts, c.update(strings.Replace(lobValuesMoveKey, "'11'", "'12'", 1)))
		parts = append(parts, ins(valueC)...)
		msgs := lobValuesAllMsgs(t, lobSeq(parts...)...)

		inserts := lobValuesInserts(msgs["10"])
		require.Len(t, inserts, 3, "%v", msgs["10"])
		assertLOBDoc(t, valueA, inserts[0])
		assertLOBDoc(t, valueB, inserts[1])
		assertLOBDoc(t, valueC, inserts[2])
	})
}
