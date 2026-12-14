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
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// These tests replay LogMiner rows, as Oracle 23ai produces them with
// lob_enabled: true, for transactions that write a row's CLOB more than once or
// rewrite the CLOB of a committed row. The delivered value must be the last one
// written. Statements use table TESTDB.T(ID, TAG, DOC); the rows of the longer
// scenarios were captured from V$LOGMNR_CONTENTS, where a LOB is written in
// chunks of about 1 KB in no fixed order. integration_lob_values_test.go runs
// the same shapes against a real database.

const lobValuesLocator = `DECLARE
 loc_c CLOB;
 buf_c VARCHAR2(6156);
 loc_b BLOB;
 buf_b RAW(6156);
 loc_nc NCLOB;
 buf_nc NVARCHAR2(6156);
BEGIN
 select "DOC" into loc_c from "TESTDB"."T" where "ID" = '10' and "TAG" = 't' for update;`

const (
	lobValuesInsert        = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10','t',EMPTY_CLOB());`
	lobValuesInsertNullTag = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('10',NULL,EMPTY_CLOB());`
	lobValuesInsertDate    = `insert into "TESTDB"."T"("ID","TAG","DOC","CREATED") values ('10','t',EMPTY_CLOB(),TO_DATE('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'));`
	lobValuesInsert99      = `insert into "TESTDB"."T"("ID","TAG","DOC") values ('99','p','small99');`
	lobValuesDatePred      = `"CREATED" = TO_DATE('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')`
	lobValuesNull          = `update "TESTDB"."T" set "DOC" = NULL where "ID" = '10' and "TAG" = 't';`
	lobValuesEmpty         = `update "TESTDB"."T" set "DOC" = EMPTY_CLOB() where "ID" = '10' and "TAG" = 't';`
	lobValuesTagUpdate     = `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '10' and "TAG" = 't';`
	lobValuesTagToNull     = `update "TESTDB"."T" set "TAG" = NULL where "ID" = '10' and "TAG" = 't';`
	lobValuesNullToTagA    = `update "TESTDB"."T" set "TAG" = 'a' where "ID" = '10' and "TAG" IS NULL;`
	lobValuesTagTToA       = `update "TESTDB"."T" set "TAG" = 'a' where "ID" = '10' and "TAG" = 't';`
	lobValuesTagAToT       = `update "TESTDB"."T" set "TAG" = 't' where "ID" = '10' and "TAG" = 'a';`
	lobValuesDelete10      = `delete from "TESTDB"."T" where "ID" = '10' and "TAG" = 't';`
	lobValuesMoveKey       = `update "TESTDB"."T" set "ID" = '11' where "ID" = '10' and "TAG" = 't';`

	lobValuesOldHead  = "AAAAAAAAAAAAAAAAAAAA" // old value, first fragment (offset 1)
	lobValuesOldTail  = "aaaaaaaaaaaaaaaaaaaa" // old value, second fragment (offset 21)
	lobValuesOld      = lobValuesOldHead + lobValuesOldTail
	lobValuesShorter  = "BBBBBBBBBBBBBBBBBBBBBBBBB" // 25 chars, shorter than the old value
	lobValuesInline30 = "0123456789abcdefghijABCDEFGHIJ"
)

// lobValuesBig is a value that Oracle stores out of row.
var lobValuesBig = strings.Repeat("abcdefghij", 900)

func lobValuesTrim(n int) string {
	return "\n  dbms_lob.trim(loc_c, " + strconv.Itoa(n) + ");\nEND;\n\n"
}

func lobValuesInline(v string) string {
	return `update "TESTDB"."T" set "DOC" = '` + v + `' where "ID" = '10' and "TAG" = 't';`
}

// lobValuesKeyed is an UPDATE of row 10 setting set, keyed by the given TAG.
func lobValuesKeyed(set, tag string) string {
	return `update "TESTDB"."T" set ` + set + ` where "ID" = '10' and "TAG" = '` + tag + `';`
}

// lobValuesLocatorFor is the SELECT_LOB_LOCATOR of row id (PK ID, TAG).
func lobValuesLocatorFor(id string) string {
	return strings.Replace(lobValuesLocator, "'10'", "'"+id+"'", 1)
}

// lobValuesLocatorTag is the SELECT_LOB_LOCATOR of row id with the given TAG.
func lobValuesLocatorTag(id, tag string) string {
	return strings.Replace(lobValuesLocatorFor(id), `"TAG" = 't'`, `"TAG" = '`+tag+`'`, 1)
}

// lobTx returns an event of transaction "tx" with no SCN yet (see lobSeq).
func lobTx(op sqlredo.Operation, redo string) *sqlredo.RedoEvent {
	return lobEv(0, "tx", op, redo)
}

func lobLocator() *sqlredo.RedoEvent { return lobTx(sqlredo.OpSelectLobLocator, lobValuesLocator) }

// lobRS returns an RS_ID in the form LogMiner reports it.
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
		case []any:
			all = append(all, lobSeq(v...)...)
		default:
			panic(fmt.Sprintf("lobSeq: unexpected %T", p))
		}
	}
	for i, ev := range all {
		ev.SCN = uint64(100 + i)
	}
	return all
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

func (c *lobClock) insert(redo string) *sqlredo.RedoEvent {
	return c.at(lobTx(sqlredo.OpInsert, redo))
}

func (c *lobClock) update(redo string) *sqlredo.RedoEvent {
	return c.at(lobTx(sqlredo.OpUpdate, redo))
}

func (c *lobClock) delete(redo string) *sqlredo.RedoEvent {
	return c.at(lobTx(sqlredo.OpDelete, redo))
}

// locator is a SELECT_LOB_LOCATOR of row 10 with the given TAG.
func (c *lobClock) locator(tag string) *sqlredo.RedoEvent {
	loc := lobValuesLocatorTag("10", tag)
	if c.date {
		loc = strings.Replace(loc, " for update;", " and "+lobValuesDatePred+" for update;", 1)
	}
	return c.at(lobTx(sqlredo.OpSelectLobLocator, loc))
}

// locatorNull is a SELECT_LOB_LOCATOR of row 10 whose TAG is NULL. Oracle
// renders it as "TAG" IS NULL, which a parser of "COL" = 'value' pairs misses.
func (c *lobClock) locatorNull() *sqlredo.RedoEvent {
	loc := strings.Replace(lobValuesLocatorFor("10"), `"TAG" = 't'`, `"TAG" IS NULL`, 1)
	return c.at(lobTx(sqlredo.OpSelectLobLocator, loc))
}

func (c *lobClock) write(data string, offset int) *sqlredo.RedoEvent {
	return c.at(lobWriteEv(0, "tx", data, offset))
}

// writeAll writes value as LOB_WRITEs of at most 1022 characters.
func (c *lobClock) writeAll(value string) []any {
	var evs []any
	for off := 0; off < len(value); off += 1022 {
		evs = append(evs, c.write(value[off:min(off+1022, len(value))], off+1))
	}
	return evs
}

func (c *lobClock) trim(n int) *sqlredo.RedoEvent {
	return c.at(lobTx(sqlredo.OpLobTrim, lobValuesTrim(n)))
}

// oldValue is the first value of row 10 as two fragments. A committed row ends
// with a LOB_TRIM (it was locked as an existing LOB), an inserted row starts
// with its INSERT.
func (c *lobClock) oldValue(inserted bool) []any {
	var evs []any
	if inserted {
		ins := lobValuesInsert
		if c.date {
			ins = lobValuesInsertDate
		}
		evs = append(evs, c.insert(ins))
	}
	evs = append(evs, c.locator("t"), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21))
	if !inserted {
		evs = append(evs, c.trim(len(lobValuesOld)))
	}
	return evs
}

// lobValuesMsg is a message of a row: operation and DOC (hasDoc false when the
// message has no DOC key).
type lobValuesMsg struct {
	op     string
	doc    any
	hasDoc bool
}

// lobValuesAllMsgs commits events as one transaction "tx" on a fresh LOB-enabled
// miner and returns the messages of every row in delivery order, by row ID.
func lobValuesAllMsgs(t *testing.T, events ...*sqlredo.RedoEvent) map[string][]lobValuesMsg {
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

	out := map[string][]lobValuesMsg{}
	for _, m := range pub.messages {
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

// lobDoc normalises the DOC column of a message: an empty LOB is []byte{} or "".
func lobDoc(v any) any {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return v
}

// lobLastDoc returns the DOC of the last message of row 10 (nil when that
// message has no DOC).
func lobLastDoc(t *testing.T, events ...*sqlredo.RedoEvent) any {
	t.Helper()
	msgs := lobValuesAllMsgs(t, events...)["10"]
	require.NotEmpty(t, msgs, "no message carried the row ID")
	return msgs[len(msgs)-1].doc
}

// lobDocsAndOps returns, per row ID, the last DOC any message carries (absent
// when none does) and the operations of its messages.
func lobDocsAndOps(t *testing.T, events ...*sqlredo.RedoEvent) (docs map[string]any, ops map[string][]string) {
	t.Helper()
	docs, ops = map[string]any{}, map[string][]string{}
	for id, msgs := range lobValuesAllMsgs(t, events...) {
		if doc, found := lastLOBDoc(msgs); found {
			docs[id] = doc
		}
		for _, m := range msgs {
			ops[id] = append(ops[id], m.op)
		}
	}
	return docs, ops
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

// assertLOBFinal asserts that the last DOC delivered is want and that no
// message after the first one carrying want has a different DOC.
func assertLOBFinal(t *testing.T, want string, msgs []lobValuesMsg) {
	t.Helper()
	last, found := lastLOBDoc(msgs)
	require.True(t, found, "no message carried DOC: %v", msgs)
	assertLOBDoc(t, want, last)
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

// lobWithRS sets only the RS_ID of ev. The RS_ID carries surrounding spaces
// here, as the redo of some logs does.
func lobWithRS(ev *sqlredo.RedoEvent, rs string) *sqlredo.RedoEvent {
	ev.RSID.Valid, ev.RSID.String = true, rs
	return ev
}

// A row's CLOB is written, rewritten, cut or patched within one transaction.
// The value delivered for row 10 must be the last one written.
func TestLOBValuesRewriteShapes(t *testing.T) {
	long := strings.Repeat("A", 30)
	longer := strings.Repeat("Z", 30)
	oldBig, newBig := strings.Repeat("A", 12000), strings.Repeat("B", 6000)
	small := lobValuesBig[:300]
	// DBMS_LOB.WRITE(l, 2, 1, 'XX') on a new locator: one LOB_WRITE at offset 1, no LOB_TRIM.
	patch := func() []*sqlredo.RedoEvent {
		return []*sqlredo.RedoEvent{lobAt(lobLocator(), lobRS(3, 0x11e72, 0x10c), 0), lobAt(lobWriteEv(0, "tx", "XX", 1), lobRS(3, 0x11e73, 0x88), 0)}
	}
	later := func(offset int, data string) []*sqlredo.RedoEvent {
		return lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11eeb, 0x18c)),
			lobLocator(), lobAt(lobWriteEv(0, "tx", data, offset), lobRS(3, 0x11f13, 0x1d8), 0))
	}
	tests := []struct {
		name   string
		events []*sqlredo.RedoEvent
		want   any
	}{
		{
			name: "inline value then out-of-row rewrite",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobTx(sqlredo.OpUpdate, lobValuesInline("small-inline-v0")), lobLocator(),
				lobWriteEv(0, "tx", "BBBBBB", 1), lobWriteEv(0, "tx", "CCCC", 7), lobTx(sqlredo.OpLobTrim, lobValuesTrim(10))),
			want: "BBBBBBCCCC",
		},
		{
			name: "NULL and EMPTY_CLOB updates then out-of-row write",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobTx(sqlredo.OpUpdate, lobValuesNull), lobTx(sqlredo.OpUpdate, lobValuesEmpty),
				lobLocator(), lobWriteEv(0, "tx", "final-value", 1), lobTx(sqlredo.OpLobTrim, lobValuesTrim(11))),
			want: "final-value",
		},
		{
			name: "long value then shorter rewrite leaves no tail",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteEv(0, "tx", long[:20], 1), lobWriteEv(0, "tx", long[20:], 21),
				lobLocator(), lobWriteEv(0, "tx", "short-v1", 1), lobTx(sqlredo.OpLobTrim, lobValuesTrim(len("short-v1")))),
			want: "short-v1",
		},
		{
			name: "short value then longer rewrite",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteEv(0, "tx", "short-v0", 1),
				lobLocator(), lobWriteEv(0, "tx", longer, 1), lobTx(sqlredo.OpLobTrim, lobValuesTrim(len(longer)))),
			want: longer,
		},
		{
			name: "out-of-row write then later inline update (RS_ID orders them)",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWithRS(lobWriteEv(0, "tx", "big-out-of-row-v0", 1), " 0x000001.00000010.0010 "),
				lobWithRS(lobTx(sqlredo.OpUpdate, lobValuesInline("small-v1")), " 0x000001.00000020.0010 ")),
			want: "small-v1",
		},
		{
			// The first LOB_WRITE of the rewrite is at offset 1023, not 1.
			name: "shorter rewrite whose first write is not at offset 1",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(oldBig, lobRS(3, 0x11d9c, 0x18c)),
				lobLocator(), lobWriteChunks(newBig, lobRS(3, 0x11dd2, 0x2c)), lobTx(sqlredo.OpLobTrim, lobValuesTrim(len(newBig)))),
			want: newBig,
		},
		{
			// SecureFile logs UPDATE ... SET DOC = EMPTY_CLOB() as a plain UPDATE.
			// The column holds an empty CLOB, not NULL.
			name: "out-of-row then EMPTY_CLOB update",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11f47, 0x18c)),
				lobAt(lobTx(sqlredo.OpUpdate, lobValuesEmpty), lobRS(3, 0x11f70, 0x4c), 0)),
			want: "",
		},
		{
			// BASICFILE has no UPDATE row for EMPTY_CLOB(): a new locator and LOB_TRIM(0).
			name: "out-of-row then new locator and trim to zero",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x12108, 0x108)),
				lobLocator(), lobTx(sqlredo.OpLobTrim, lobValuesTrim(0))),
			want: "",
		},
		{
			// DBMS_LOB.TRIM(l, 100): a new locator and LOB_TRIM(100), no LOB_WRITE.
			name: "out-of-row then new locator and trim to 100",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11ebd, 0x18c)),
				lobLocator(), lobTx(sqlredo.OpLobTrim, lobValuesTrim(100))),
			want: lobValuesBig[:100],
		},

		// A write at an offset past 1 patches or extends the earlier value and
		// does not replace it.
		{
			name: "patch at offset 1, inserted large value",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(lobValuesBig, lobRS(3, 0x11e48, 0x18c)), patch()),
			want: "XX" + lobValuesBig[2:],
		},
		{
			// BASICFILE out of row stores even a small value outside the row, so it
			// emits the same rows as a large one.
			name: "patch at offset 1, inserted small value (BASICFILE out of row)",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(small, lobRS(3, 0x1239e, 0x190)), patch()),
			want: "XX" + small[2:],
		},
		{
			name: "patch at offset 1, committed row rewritten large",
			events: lobSeq(lobLocator(), lobWriteChunks(lobValuesBig, lobRS(3, 0x11e83, 0x5c)),
				lobTx(sqlredo.OpLobTrim, lobValuesTrim(len(lobValuesBig))), patch()),
			want: "XX" + lobValuesBig[2:],
		},
		{name: "writeappend at the end", events: later(len(lobValuesBig)+1, "ZZZZZ"), want: lobValuesBig + "ZZZZZ"},
		{name: "patch at offset 11", events: later(11, "XX"), want: lobValuesBig[:10] + "XX" + lobValuesBig[12:]},
		{
			name: "second locator appends at offset 6",
			events: lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteEv(0, "tx", "aaaaa", 1),
				lobLocator(), lobWriteEv(0, "tx", "bbbbb", 6)),
			want: "aaaaabbbbb",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertLOBDoc(t, test.want, lobLastDoc(t, test.events...))
		})
	}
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
			doc := lobLastDoc(t, lobSeq(
				lobTx(sqlredo.OpInsert, lobValuesInsert),
				lobLocator(),
				lobAt(lobWriteEv(0, "tx", "out-of-row-value", 1), test.writeRS, test.writeSSN),
				lobAt(lobTx(sqlredo.OpUpdate, lobValuesInline("inline-value")), test.inlineRS, test.inlineSSN),
			)...)
			assertLOBDoc(t, test.want, doc)
		})
	}
}

// A transaction rewrites the out-of-row CLOB of committed row 20, which has no
// DML UPDATE in the redo, next to other DML on the table. Row 20's value must
// be delivered as its own UPDATE and not leak into, or blank, the other rows.
func TestLOBValuesOtherRowsInTransaction(t *testing.T) {
	tests := []struct {
		name       string
		events     []*sqlredo.RedoEvent
		wantDocs   map[string]any
		wantNoDoc  []string
		wantUpdate []string // rows whose only message must be an UPDATE
	}{
		{
			name: "row 21 inserted with a large CLOB",
			events: lobSeq(
				lobTx(sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("21")), lobWriteEv(0, "tx", "row-21-value", 1),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")), lobWriteEv(0, "tx", "row-20-new-value-longer", 1),
				lobTx(sqlredo.OpLobTrim, lobValuesTrim(23)),
			),
			wantDocs:   map[string]any{"21": "row-21-value", "20": "row-20-new-value-longer"},
			wantUpdate: []string{"20"},
		},
		{
			name: "non-LOB column of row 21 updated",
			events: lobSeq(
				lobTx(sqlredo.OpUpdate, `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '21' and "TAG" = 't';`),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")), lobWriteEv(0, "tx", "row-20-new-value", 1),
				lobTx(sqlredo.OpLobTrim, lobValuesTrim(16)),
			),
			wantDocs:  map[string]any{"20": "row-20-new-value"},
			wantNoDoc: []string{"21"},
		},
		{
			// Oracle emits the small inline CLOB of row 21 as an extra LOB-only UPDATE.
			name: "row 21 inserted with a small inline CLOB",
			events: lobSeq(
				lobTx(sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("20")), lobWriteEv(0, "tx", "row-20-new-value", 1),
				lobTx(sqlredo.OpLobTrim, lobValuesTrim(16)),
				lobTx(sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = 'row-21-inline' where "ID" = '21' and "TAG" = 't';`),
			),
			wantDocs: map[string]any{"21": "row-21-inline", "20": "row-20-new-value"},
		},
		{
			// A savepoint rollback of a LOB write is a LOB-only UPDATE setting
			// EMPTY_CLOB() with no key values. It must not blank the inserted rows.
			name: "rolled back LOB write after two inserts",
			events: lobSeq(
				lobTx(sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('21','t',EMPTY_CLOB());`),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("21")), lobWriteEv(0, "tx", "row-21-value", 1),
				lobTx(sqlredo.OpInsert, `insert into "TESTDB"."T"("ID","TAG","DOC") values ('22','t',EMPTY_CLOB());`),
				lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor("22")), lobWriteEv(0, "tx", "row-22-value", 1),
				lobTx(sqlredo.OpUpdate, `update "TESTDB"."T" set "DOC" = EMPTY_CLOB();`),
			),
			wantDocs: map[string]any{"21": "row-21-value", "22": "row-22-value"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			docs, ops := lobDocsAndOps(t, test.events...)
			for id, want := range test.wantDocs {
				assert.Equal(t, want, docs[id], "row %s", id)
			}
			for _, id := range test.wantNoDoc {
				assert.NotContains(t, docs, id, "row %s must not receive another row's CLOB", id)
			}
			for _, id := range test.wantUpdate {
				assert.Equal(t, []string{"update"}, ops[id], "row %s is delivered as an UPDATE", id)
			}
		})
	}
}

// A committed row's CLOB is written out of row, then set inline, then another
// column is updated. The UPDATE of the other column must not carry the earlier
// large value.
func TestLOBValuesOtherColumnUpdateAfterInline(t *testing.T) {
	large := func() []any {
		return []any{
			lobAt(lobLocator(), lobRS(3, 0x11fa5, 0x5c), 0),
			lobWriteChunks(lobValuesBig, lobRS(3, 0x11fa5, 0x5c)),
			lobAt(lobTx(sqlredo.OpLobTrim, lobValuesTrim(len(lobValuesBig))), lobRS(3, 0x11fd7, 0x10), 0),
		}
	}
	small := func() *sqlredo.RedoEvent {
		return lobAt(lobTx(sqlredo.OpUpdate, lobValuesInline("small-v1")), lobRS(3, 0x11fd8, 0x14c), 0)
	}
	tag := func() *sqlredo.RedoEvent {
		return lobAt(lobTx(sqlredo.OpUpdate, lobValuesTagUpdate), lobRS(3, 0x11fd9, 0x20), 0)
	}
	tests := []struct {
		name   string
		events []any
		want   any
	}{
		{name: "committed row: large, small, tag", events: append(large(), small(), tag()), want: "small-v1"},
		{name: "committed row: large, tag, small", events: append(large(), tag(), small()), want: "small-v1"},
		{name: "committed row: large, tag", events: append(large(), tag()), want: lobValuesBig},
		{name: "committed row: large, null, tag", events: append(large(), lobAt(lobTx(sqlredo.OpUpdate, lobValuesNull), lobRS(3, 0x11fd8, 0x14c), 0), tag()), want: nil},
		{
			name: "inserted row: large, small, tag",
			events: []any{
				lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(),
				lobWriteChunks(lobValuesBig, lobRS(3, 0x11f47, 0x18c)),
				lobAt(lobTx(sqlredo.OpUpdate, lobValuesInline("small-v1")), lobRS(3, 0x11f70, 0x4c), 0),
				lobAt(lobTx(sqlredo.OpUpdate, lobValuesTagUpdate), lobRS(3, 0x11f71, 0x20), 0),
			},
			want: "small-v1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			docs, _ := lobDocsAndOps(t, lobSeq(test.events...)...)
			assertLOBDoc(t, test.want, docs["10"])
		})
	}
}

// lobScenario is a transaction built on a lobClock, whose row 10 must end with
// want. A row that starts with an INSERT must also have it delivered first.
type lobScenario struct {
	name   string
	date   bool // the table has a DATE column that locators and UPDATEs name
	events func(c *lobClock) []any
	want   string
	check  func(t *testing.T, msgs []lobValuesMsg)
}

func runLOBScenarios(t *testing.T, tests []lobScenario) {
	t.Helper()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{date: test.date}
			msgs := lobValuesAllMsgs(t, lobSeq(test.events(c)...)...)["10"]
			assertLOBFinal(t, test.want, msgs)
			if test.check != nil {
				test.check(t, msgs)
			}
		})
	}
}

// bothRows returns the scenario for an inserted row and for a committed row.
func bothRows(test lobScenario, events func(c *lobClock, inserted bool) []any) []lobScenario {
	var out []lobScenario
	for _, inserted := range []bool{true, false} {
		sc := test
		sc.name += "/committed row"
		if inserted {
			sc.name = test.name + "/inserted row"
		}
		sc.events = func(c *lobClock) []any { return events(c, inserted) }
		out = append(out, sc)
	}
	return out
}

// A large value, NULL, then a shorter large value: the shorter one is a new LOB
// (a keyed EMPTY_CLOB() UPDATE, a locator and LOB_WRITEs from offset 1, no
// LOB_TRIM). The tail of the first value must not survive.
func TestLOBValuesNullThenShorterRewrite(t *testing.T) {
	runLOBScenarios(t, bothRows(lobScenario{name: "large, NULL, shorter large", want: lobValuesShorter}, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), c.update(lobValuesNull), c.update(lobValuesEmpty), c.locator("t"), c.write(lobValuesShorter, 1))
	}))
}

// The TAG of a row, and so the WHERE clause of its redo, changes between two
// operations on its LOB. Both locators name one row, so the second operation
// applies to the value written under the old TAG.
func TestLOBValuesIdentityChanges(t *testing.T) {
	rewrite1, rewrite2 := strings.Repeat("B", 25), strings.Repeat("C", 35)
	final := strings.Repeat("S", 7000)
	dateTagUpdate := `update "TESTDB"."T" set "TAG" = 't2' where "ID" = '10' and "TAG" = 't' and ` + lobValuesDatePred + `;`
	trimOp := func(c *lobClock) []any { return []any{c.locator("t2"), c.trim(10)} }
	appendOp := func(c *lobClock) []any { return []any{c.locator("t2"), c.write("ZZZZZ", len(lobValuesOld)+1)} }
	rewriteOp := func(c *lobClock) []any {
		return []any{c.locator("t2"), c.write(lobValuesShorter, 1), c.trim(len(lobValuesShorter))}
	}
	// insertedFirst checks that an inserted row's INSERT carries the final value.
	insertedFirst := func(want string) func(*testing.T, []lobValuesMsg) {
		return func(t *testing.T, msgs []lobValuesMsg) {
			require.NotEmpty(t, msgs)
			assert.Equal(t, "insert", msgs[0].op)
			assertLOBDoc(t, want, msgs[0].doc)
		}
	}

	var tests []lobScenario
	afterTagUpdate := func(tagUpdate string, op func(c *lobClock) []any) func(c *lobClock, inserted bool) []any {
		return func(c *lobClock, inserted bool) []any {
			return append(append(c.oldValue(inserted), c.update(tagUpdate)), op(c)...)
		}
	}
	tests = append(tests,
		bothRows(lobScenario{name: "TAG update then trim", want: lobValuesOld[:10]}, afterTagUpdate(lobValuesTagUpdate, trimOp))...)
	tests = append(tests,
		bothRows(lobScenario{name: "TAG update then writeappend", want: lobValuesOld + "ZZZZZ"}, afterTagUpdate(lobValuesTagUpdate, appendOp))...)
	tests = append(tests,
		bothRows(lobScenario{name: "TAG update then shorter rewrite", want: lobValuesShorter}, afterTagUpdate(lobValuesTagUpdate, rewriteOp))...)
	// With a DATE column the UPDATE's WHERE names it too, the locators carry it.
	tests = append(tests,
		bothRows(lobScenario{name: "DATE column, TAG update then trim", date: true, want: lobValuesOld[:10]}, afterTagUpdate(dateTagUpdate, trimOp))...)
	tests = append(tests,
		bothRows(lobScenario{name: "DATE column, TAG update then writeappend", date: true, want: lobValuesOld + "ZZZZZ"}, afterTagUpdate(dateTagUpdate, appendOp))...)
	for i := range tests {
		if tests[i].date && strings.HasSuffix(tests[i].name, "/inserted row") {
			tests[i].check = insertedFirst(tests[i].want)
		}
	}

	tests = append(tests, bothRows(lobScenario{name: "TAG flips back between two rewrites", want: rewrite2}, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted),
			c.update(lobValuesTagUpdate),
			c.locator("t2"), c.write(rewrite1, 1), c.trim(len(rewrite1)),
			c.update(lobValuesKeyed(`"TAG" = 't'`, "t2")),
			c.locator("t"), c.write(rewrite2, 1), c.trim(len(rewrite2)),
		)
	})...)

	tests = append(tests,
		lobScenario{
			// The redo after the tag change is keyed by the new TAG. The final value
			// must not be followed by an update delivering an empty CLOB.
			name: "inserted, TAG update, NULL, then large rewrite under the new TAG",
			want: final,
			events: func(c *lobClock) []any {
				return append(c.oldValue(true),
					c.update(lobValuesTagUpdate),
					c.update(lobValuesKeyed(`"DOC" = NULL`, "t2")),
					c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "t2")),
					c.locator("t2"), c.write(final[:3500], 1), c.write(final[3500:], 3501))
			},
		},
		lobScenario{
			name: "inserted, one UPDATE sets an inline value and the TAG, then large rewrite",
			want: final,
			events: func(c *lobClock) []any {
				return append(c.oldValue(true),
					c.update(lobValuesKeyed(`"DOC" = '`+strings.Repeat("m", 200)+`', "TAG" = 'm'`, "t")),
					c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "m")),
					c.locator("m"), c.write(final[:3500], 1), c.write(final[3500:], 3501))
			},
		},
	)

	// A locator column goes to or from NULL: the locators before and after name
	// different column sets ({ID} and {ID, TAG}) but belong to one row.
	tests = append(tests,
		lobScenario{
			name: "inserted, NULL TAG to a TAG, then trim",
			want: lobValuesOld[:10],
			events: func(c *lobClock) []any {
				return []any{
					c.insert(lobValuesInsertNullTag),
					c.locatorNull(), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21),
					c.update(lobValuesNullToTagA),
					c.locator("a"), c.trim(10),
				}
			},
		},
		lobScenario{
			name: "inserted, TAG to NULL, then writeappend",
			want: lobValuesOld + "ZZZZZ",
			events: func(c *lobClock) []any {
				return append(c.oldValue(true), c.update(lobValuesTagToNull), c.locatorNull(), c.write("ZZZZZ", len(lobValuesOld)+1))
			},
		},
		lobScenario{
			name: "committed row with a NULL TAG, NULL to a TAG, then trim",
			want: lobValuesOld[:10],
			events: func(c *lobClock) []any {
				return []any{
					c.locatorNull(), c.write(lobValuesOldHead, 1), c.write(lobValuesOldTail, 21), c.trim(len(lobValuesOld)),
					c.update(lobValuesNullToTagA),
					c.locator("a"), c.trim(10),
				}
			},
		},
	)

	// INSERT small; TAG t -> a; a LOB-only UPDATE under TAG a (an intermediate
	// identity); TAG back to t; a last inline UPDATE. No LOB_WRITE rows. The last
	// value must be delivered last, not the intermediate UPDATE after the INSERT.
	for _, middle := range []struct{ name, set string }{
		{"an inline value", `'` + strings.Repeat("m", 20) + `'`},
		{"EMPTY_CLOB()", `EMPTY_CLOB()`},
	} {
		tests = append(tests, lobScenario{
			name: "inline UPDATEs across TAG changes, with " + middle.name + " in the middle",
			want: "ffffffffff",
			events: func(c *lobClock) []any {
				return []any{
					c.insert(lobValuesInsert),
					c.update(lobValuesKeyed(`"DOC" = '`+strings.Repeat("s", 30)+`'`, "t")),
					c.update(lobValuesTagTToA),
					c.update(lobValuesKeyed(`"DOC" = `+middle.set, "a")),
					c.update(lobValuesTagAToT),
					c.update(lobValuesKeyed(`"DOC" = 'ffffffffff'`, "t")),
				}
			},
		})
	}
	runLOBScenarios(t, tests)
}

// An inline value set by an UPDATE is the base of the writes that follow it.
// BASICFILE in row logs a small value only in the UPDATE's SET clause. When
// DBMS_LOB.WRITEAPPEND grows it past the in-row limit, Oracle logs only the
// appended part, as a LOB_WRITE at offset 31 here (51 in the captured redo).
// The delivered value must keep the inline part, not pad it with spaces.
// DBMS_LOB.TRIM(l, N) after an inline UPDATE is a locator and LOB_TRIM(N) with
// no LOB_WRITE, and the trim must cut the value held in the UPDATE.
func TestLOBValuesWriteAfterInlineValue(t *testing.T) {
	const (
		tail  = "TAILTAILTAILTAILTAILTAILTAILTAIL"
		first = len(lobValuesInline30) + 1
	)
	inlineUpdate := func(c *lobClock) *sqlredo.RedoEvent {
		return c.update(lobValuesKeyed(`"DOC" = '`+lobValuesInline30+`'`, "t"))
	}
	var tests []lobScenario
	add := func(name, want string, events func(c *lobClock, inserted bool) []any) {
		tests = append(tests, bothRows(lobScenario{name: name, want: want}, events)...)
	}
	add("append", lobValuesInline30+tail, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.write(tail, first))
	})
	add("append, then trim", lobValuesInline30+tail[:10], func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.write(tail, first),
			c.locator("t"), c.trim(len(lobValuesInline30)+10))
	})
	add("trim into the inline value, then append", lobValuesInline30[:20]+tail, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.trim(20), c.locator("t"), c.write(tail, 21))
	})
	add("write inside the inline value", lobValuesInline30[:10]+"XXXXX"+lobValuesInline30[15:], func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.write("XXXXX", 11))
	})
	add("write across the end of the inline value", lobValuesInline30[:24]+tail, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.write(tail, 25))
	})
	add("write before the inline value is ignored", lobValuesInline30+tail, func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), c.locator("t"), c.write("zzzzzzzz", 31), inlineUpdate(c), c.locator("t"), c.write(tail, first))
	})
	add("trim of an out-of-row value set inline", lobValuesInline30[:10], func(c *lobClock, inserted bool) []any {
		return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.trim(10))
	})
	tests = append(tests, lobScenario{
		name: "inserted row, inline value only, then trim",
		want: lobValuesInline30[:10],
		events: func(c *lobClock) []any {
			return []any{c.insert(lobValuesInsert), inlineUpdate(c), c.locator("t"), c.trim(10)}
		},
	})
	// With no inline value in the transaction the base is not in the redo, so
	// it is padded (a documented limitation).
	tests = append(tests,
		lobScenario{
			name: "no inline value, inserted row",
			want: strings.Repeat(" ", len(lobValuesInline30)) + tail,
			events: func(c *lobClock) []any {
				return []any{c.insert(lobValuesInsert), c.locator("t"), c.write(tail, first)}
			},
		},
		lobScenario{
			name: "no inline value, committed row",
			want: strings.Repeat(" ", len(lobValuesInline30)) + tail,
			events: func(c *lobClock) []any {
				return []any{c.locator("t"), c.write(tail, first)}
			},
		},
	)
	runLOBScenarios(t, tests)
}

// A committed row is rewritten in a transaction with and without an unrelated
// INSERT (row 99) as its first event. The INSERT must not change which row the
// UPDATEs and locators belong to.
func TestLOBValuesCommittedRowWithUnrelatedInsert(t *testing.T) {
	shapes := []struct {
		name   string
		want   string
		events func(c *lobClock) []any
	}{
		{
			// The shorter large value is a new LOB, with no LOB_TRIM.
			name: "large, NULL, shorter large, tag",
			want: lobValuesShorter,
			events: func(c *lobClock) []any {
				return append(c.oldValue(false),
					c.update(lobValuesKeyed(`"DOC" = NULL`, "t")),
					c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "t")),
					c.locator("t"), c.write(lobValuesShorter, 1),
					c.update(lobValuesTagUpdate),
				)
			},
		},
		{
			name: "large, small, trim, tag, trim",
			want: lobValuesInline30[:5],
			events: func(c *lobClock) []any {
				return append(c.oldValue(false),
					c.update(lobValuesKeyed(`"DOC" = '`+lobValuesInline30+`'`, "t")),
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
					parts = append(parts, c.insert(lobValuesInsert99))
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

// lobNullCols is the number of nullable columns N1..N4 of the many-rows tests.
const lobNullCols = 4

// lobNullSet reports which of N1..N4 row i sets to 'x': bit k-1 of i is Nk, so
// rows 1..10 all have a different pattern.
func lobNullSet(i int) [lobNullCols]bool {
	var set [lobNullCols]bool
	for k := range set {
		set[k] = i&(1<<k) != 0
	}
	return set
}

// lobNullInsert is the INSERT of row i with an empty CLOB.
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

func (c *lobClock) nullLocator(i int, tag string) *sqlredo.RedoEvent {
	loc := strings.Replace(lobValuesLocator, `"ID" = '10' and "TAG" = 't'`, lobNullWhere(i, tag), 1)
	return c.at(lobTx(sqlredo.OpSelectLobLocator, loc))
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
		parts = append(parts, c.insert(lobNullInsert(i)), c.nullLocator(i, "t"))
		if i%2 == 1 {
			parts = append(parts, c.write(v, 1))
			continue
		}
		parts = append(parts, c.write(v[:10000], 1), c.write(v[10000:], 10001))
	}
	return parts
}

// One transaction inserts ten rows with a 20000 character CLOB and a different
// NULL pattern over N1..N4. A locator does not capture a column that reads IS
// NULL, so each pattern gives the locator its own set of columns. Each row must
// keep its own value.
func TestLOBValuesManyNullPatterns(t *testing.T) {
	trimTo := func(i int) int { return 100 + i }
	tests := []struct {
		name  string
		after func(c *lobClock) []any
		check func(t *testing.T, i int, msgs []lobValuesMsg)
	}{
		{
			name:  "inserts",
			after: func(*lobClock) []any { return nil },
			check: func(t *testing.T, i int, msgs []lobValuesMsg) { assertLOBFinal(t, lobNullValue(i), msgs) },
		},
		{
			name: "then every TAG is updated and the CLOB trimmed through the new TAG",
			after: func(c *lobClock) []any {
				var parts []any
				for i := 1; i <= 10; i++ {
					upd := fmt.Sprintf(`update "TESTDB"."T" set "TAG" = 't2' where %s;`, lobNullWhere(i, "t"))
					parts = append(parts, c.update(upd), c.nullLocator(i, "t2"), c.trim(trimTo(i)))
				}
				return parts
			},
			check: func(t *testing.T, i int, msgs []lobValuesMsg) { assertLOBFinal(t, lobNullValue(i)[:trimTo(i)], msgs) },
		},
		{
			name: "then rows 9 and 10 are deleted",
			after: func(c *lobClock) []any {
				var parts []any
				for _, i := range []int{9, 10} {
					parts = append(parts, c.delete(fmt.Sprintf(`delete from "TESTDB"."T" where %s;`, lobNullWhere(i, "t"))))
				}
				return parts
			},
			check: func(t *testing.T, i int, msgs []lobValuesMsg) {
				if i <= 8 {
					assertLOBFinal(t, lobNullValue(i), msgs)
					return
				}
				assert.Equal(t, "delete", msgs[len(msgs)-1].op, "row %d must end with its DELETE: %v", i, msgs)
				for _, m := range msgs[:len(msgs)-1] {
					assert.NotEqual(t, "delete", m.op, "row %d: DELETE delivered more than once: %v", i, msgs)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			parts := lobNullInserts(c)
			msgs := lobValuesAllMsgs(t, lobSeq(append(parts, test.after(c)...)...)...)
			for i := 1; i <= 10; i++ {
				t.Run("row "+strconv.Itoa(i), func(t *testing.T) {
					rowMsgs := msgs[strconv.Itoa(i)]
					require.NotEmpty(t, rowMsgs, "row %d was not delivered", i)
					test.check(t, i, rowMsgs)
				})
			}
		})
	}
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

// lobKeyScript builds the redo of a transaction that moves and reuses primary
// keys on table T. A value of up to lobInlineMax characters is logged inline,
// as the SET clause of an UPDATE, and a longer one as LOB_WRITEs.
type lobKeyScript struct {
	c     *lobClock
	parts []any
}

const lobInlineMax = 4000

func (s *lobKeyScript) set(id, value string) {
	if len(value) <= lobInlineMax {
		s.parts = append(s.parts, s.c.update(`update "TESTDB"."T" set "DOC" = '`+value+`' where "ID" = '`+id+`' and "TAG" = 't';`))
		return
	}
	s.parts = append(s.parts, s.c.update(`update "TESTDB"."T" set "DOC" = EMPTY_CLOB() where "ID" = '`+id+`' and "TAG" = 't';`),
		s.c.at(lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor(id))))
	s.parts = append(s.parts, s.c.writeAll(value)...)
}

func (s *lobKeyScript) ins(id, value string) *lobKeyScript {
	if len(value) <= lobInlineMax {
		s.parts = append(s.parts, s.c.insert(strings.Replace(lobValuesInsert, "'10'", "'"+id+"'", 1)))
		s.set(id, value)
		return s
	}
	return s.insWritten(id, value)
}

// insWritten is ins with the value logged as LOB_WRITEs whatever its size, as
// BASICFILE does for a value that it stores out of row.
func (s *lobKeyScript) insWritten(id, value string) *lobKeyScript {
	s.parts = append(s.parts, s.c.insert(strings.Replace(lobValuesInsert, "'10'", "'"+id+"'", 1)))
	s.parts = append(s.parts, s.c.at(lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor(id))))
	s.parts = append(s.parts, s.c.writeAll(value)...)
	return s
}

func (s *lobKeyScript) rw(id, value string) *lobKeyScript {
	s.set(id, value)
	return s
}

func (s *lobKeyScript) mv(from, to string) *lobKeyScript {
	s.parts = append(s.parts, s.c.update(`update "TESTDB"."T" set "ID" = '`+to+`' where "ID" = '`+from+`' and "TAG" = 't';`))
	return s
}

func (s *lobKeyScript) del(id string) *lobKeyScript {
	s.parts = append(s.parts, s.c.delete(strings.Replace(lobValuesDelete10, "'10'", "'"+id+"'", 1)))
	return s
}

func (s *lobKeyScript) trim(id string, n int) *lobKeyScript {
	s.parts = append(s.parts, s.c.at(lobTx(sqlredo.OpSelectLobLocator, lobValuesLocatorFor(id))), s.c.trim(n))
	return s
}

// byID returns the messages of every row, by row ID.
func (s *lobKeyScript) byID(t *testing.T) map[string][]lobValuesMsg {
	t.Helper()
	return lobValuesAllMsgs(t, lobSeq(s.parts...)...)
}

func (s *lobKeyScript) msgs(t *testing.T) []lobValuesMsg {
	t.Helper()
	var all []lobValuesMsg
	byID := s.byID(t)
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		all = append(all, byID[id]...)
	}
	return all
}

// lobBrief describes a value of one repeated character as "c*n", so that a
// failure stays readable.
func lobBrief(v any) string {
	str, isString := lobDoc(v).(string)
	if !isString || str == "" || strings.Count(str, str[:1]) != len(str) {
		return fmt.Sprintf("%.20v", v)
	}
	return fmt.Sprintf("%s*%d", str[:1], len(str))
}

// docsOf returns the DOC of every message of the given operation, as lobBrief.
func docsOf(msgs []lobValuesMsg, op string) []string {
	var docs []string
	for _, m := range msgs {
		if m.op == op && m.hasDoc {
			docs = append(docs, lobBrief(m.doc))
		}
	}
	return docs
}

// A key is deleted, or moved away, and inserted again in one transaction. Each
// row keeps its own CLOB, with no stale tail of the earlier row. The key-change
// UPDATE of an inserted row carries no CLOB, so its value is that of its
// INSERT; that of a committed row that was rewritten is that of its UPDATE. A
// small value that Oracle logs inline belongs to the row it was set on, even
// when another row of the transaction carries the same key at another time.
func TestLOBValuesKeyReuse(t *testing.T) {
	val := strings.Repeat
	valueA := val("A123456789", 2000)
	valueB := val("b123456789", 1500)

	t.Run("deleted then inserted again with a shorter value", func(t *testing.T) {
		c := &lobClock{}
		s := &lobKeyScript{c: c, parts: c.oldValue(true)}
		s.del("10").insWritten("10", lobValuesShorter)
		msgs := s.byID(t)["10"]
		var ops []string
		for _, m := range msgs {
			ops = append(ops, m.op)
		}
		assert.Equal(t, []string{"insert", "delete", "insert"}, ops)
		last := msgs[len(msgs)-1]
		require.True(t, last.hasDoc)
		assertLOBDoc(t, lobValuesShorter, last.doc)
		assertLOBFinal(t, lobValuesShorter, msgs)
	})

	for _, b := range []struct {
		name string
		n    int
	}{{"large B", 15000}, {"small B", 50}} {
		valueB := valueB[:b.n]

		t.Run("key of inserted A moved, "+b.name+" inserted under it", func(t *testing.T) {
			// B's value is logged as LOB_WRITEs even when small.
			msgs := (&lobKeyScript{c: &lobClock{}}).ins("10", valueA).mv("10", "11").insWritten("10", valueB).byID(t)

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

		t.Run("key of rewritten committed A moved, "+b.name+" inserted under it", func(t *testing.T) {
			// A's CLOB is rewritten: a keyed EMPTY_CLOB(), a locator, the new value.
			msgs := (&lobKeyScript{c: &lobClock{}}).rw("10", valueA).mv("10", "11").insWritten("10", valueB).byID(t)

			inserts := lobValuesInserts(msgs["10"])
			require.Len(t, inserts, 1, "%v", msgs["10"])
			assertLOBDoc(t, valueB, inserts[0])
			assertLOBFinal(t, valueB, msgs["10"][len(msgs["10"])-1:])
			a, found := lastLOBDoc(msgs["11"])
			require.True(t, found, "A's new value was never delivered: %v", msgs)
			assertLOBDoc(t, valueA, a)
		})
	}

	// A is inserted at 10 and B at 12, then the keys move: A ends at endA, B at
	// 10. When trimmed, A is cut to 300 and B to 200, so that a trim applied to
	// the wrong row shows.
	for _, test := range []struct {
		name  string
		moves [][2]string
		endA  string
	}{
		{"another row updated onto the vacated key", [][2]string{{"10", "11"}, {"12", "10"}}, "11"},
		{"primary keys swapped through a temporary id", [][2]string{{"10", "99"}, {"12", "10"}, {"99", "12"}}, "12"},
	} {
		for _, trim := range []bool{false, true} {
			suffix := " without trims"
			if trim {
				suffix = " then trimmed to different lengths"
			}
			t.Run(test.name+suffix, func(t *testing.T) {
				s := (&lobKeyScript{c: &lobClock{}}).ins("10", valueA).ins("12", valueB)
				for _, mv := range test.moves {
					s.mv(mv[0], mv[1])
				}
				wantA, wantB := valueA, valueB
				if trim {
					s.trim(test.endA, 300).trim("10", 200)
					wantA, wantB = valueA[:300], valueB[:200]
				}
				msgs := s.byID(t)

				inserts := lobValuesInserts(msgs["10"])
				require.Len(t, inserts, 1, "%v", msgs["10"])
				assertLOBDoc(t, wantA, inserts[0])
				inserts = lobValuesInserts(msgs["12"])
				require.Len(t, inserts, 1, "%v", msgs["12"])
				assertLOBDoc(t, wantB, inserts[0])
			})
		}
	}

	// A moves away, B is inserted under A's key and deleted, A moves back and is
	// trimmed. B's value must not reach A.
	t.Run("original row returns to its key", func(t *testing.T) {
		s := &lobKeyScript{c: &lobClock{}}
		s.ins("10", valueA).mv("10", "11").ins("10", valueB).del("10").mv("11", "10").trim("10", 100)
		msgs := s.byID(t)

		inserts := lobValuesInserts(msgs["10"])
		require.Len(t, inserts, 2, "%v", msgs["10"])
		assertLOBDoc(t, valueA[:100], inserts[0])
	})

	t.Run("key reused twice", func(t *testing.T) {
		valueC := val("c123456789", 1200)
		s := &lobKeyScript{c: &lobClock{}}
		s.ins("10", valueA).mv("10", "11").ins("10", valueB).mv("10", "12").ins("10", valueC)
		msgs := s.byID(t)

		inserts := lobValuesInserts(msgs["10"])
		require.Len(t, inserts, 3, "%v", msgs["10"])
		assertLOBDoc(t, valueA, inserts[0])
		assertLOBDoc(t, valueB, inserts[1])
		assertLOBDoc(t, valueC, inserts[2])
	})

	t.Run("committed row moves away and returns, rewritten small", func(t *testing.T) {
		// The committed row (id 3) has no event until it is moved.
		b := val("b", 11984)
		s := &lobKeyScript{c: &lobClock{}}
		s.mv("3", "6").ins("3", b).mv("3", "0").mv("6", "3").rw("3", val("x", 50))
		msgs := s.msgs(t)
		require.Equal(t, []string{lobBrief(b)}, docsOf(msgs, "insert"), "B's INSERT must carry B's own value")
		assert.Contains(t, docsOf(msgs, "update"), lobBrief(val("x", 50)), "the rewrite of the committed row must be delivered")
	})

	t.Run("two inserts under the id of a committed row", func(t *testing.T) {
		x, y := val("x", 11524), val("y", 9291)
		s := &lobKeyScript{c: &lobClock{}}
		s.ins("5", x).mv("5", "7").ins("5", y).mv("5", "0").mv("6", "5").rw("5", val("c", 50))
		msgs := s.msgs(t)
		assert.ElementsMatch(t, []string{lobBrief(x), lobBrief(y)}, docsOf(msgs, "insert"))
		assert.Contains(t, docsOf(msgs, "update"), lobBrief(val("c", 50)))
	})

	t.Run("committed row rewritten small, moved, key reused", func(t *testing.T) {
		n := val("n", 19572)
		s := &lobKeyScript{c: &lobClock{}}
		s.rw("5", val("r", 50)).mv("5", "4").ins("5", n)
		msgs := s.msgs(t)
		assert.Equal(t, []string{lobBrief(n)}, docsOf(msgs, "insert"))
		assert.Contains(t, docsOf(msgs, "update"), lobBrief(val("r", 50)), "the 50 characters of the moved row were lost")
	})

	t.Run("small insert under the key of a row that returns and is trimmed", func(t *testing.T) {
		a, small := val("a", 14874), val("s", 50)
		s := &lobKeyScript{c: &lobClock{}}
		s.ins("5", a).mv("5", "6").ins("5", small).mv("5", "2").mv("6", "5").trim("5", 87)
		msgs := s.msgs(t)
		assert.ElementsMatch(t, []string{lobBrief(a[:87]), lobBrief(small)}, docsOf(msgs, "insert"))
	})
}

// Under key-only supplemental logging (ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY)
// COLUMNS) the WHERE clauses of one row list different columns within one
// transaction: the key only, or the key and the columns the statement changed
// the row from. These helpers build the redo captured from Oracle 23 Free for
// a table T(ID PRIMARY KEY, TAG, DOC).

// lobKeyOnlyWhere is a WHERE clause on ID, and on TAG when tag is not empty.
func lobKeyOnlyWhere(id, tag string) string {
	where := `"ID" = '` + id + `'`
	if tag != "" {
		where += ` and "TAG" = '` + tag + `'`
	}
	return where
}

func (c *lobClock) koInsert(id, tag string) *sqlredo.RedoEvent {
	return c.insert(`insert into "TESTDB"."T"("ID","TAG","DOC") values ('` + id + `','` + tag + `',EMPTY_CLOB());`)
}

// koUpdate is an UPDATE of set (the session sets NO_ROWID_IN_STMT, so no ROWID predicate).
func (c *lobClock) koUpdate(set, id, tag string) *sqlredo.RedoEvent {
	return c.update(`update "TESTDB"."T" set ` + set + ` where ` + lobKeyOnlyWhere(id, tag) + `;`)
}

func (c *lobClock) koLocator(id, tag string) *sqlredo.RedoEvent {
	loc := strings.Replace(lobValuesLocator, `"ID" = '10' and "TAG" = 't' for update;`, lobKeyOnlyWhere(id, tag)+` for update;`, 1)
	return c.at(lobTx(sqlredo.OpSelectLobLocator, loc))
}

// TestLOBValuesKeyOnlySupplementalLogging checks that a row whose statements
// name it by different column sets is one row: its INSERT carries the last LOB
// value written and no extra LOB-only UPDATE is delivered.
func TestLOBValuesKeyOnlySupplementalLogging(t *testing.T) {
	big := func(ch string, n int) string { return strings.Repeat(ch, n) }
	tests := []struct {
		name   string
		events func(c *lobClock) []any
		// want is the DOC of the INSERT of each row, and ops the operations of
		// each row's messages.
		want map[string]string
		ops  map[string][]string
	}{
		{
			name: "inline LOB rewritten, then another column updated",
			events: func(c *lobClock) []any {
				return []any{
					c.koInsert("1", "a"),
					c.koUpdate(`"DOC" = 'ins1'`, "1", "a"),
					c.koUpdate(`"DOC" = 'upd1'`, "1", ""),
					c.koUpdate(`"TAG" = 'b'`, "1", "a"),
				}
			},
			want: map[string]string{"1": "upd1"},
			ops:  map[string][]string{"1": {"insert", "update"}},
		},
		{
			name: "locator LOB rewritten, then another column updated",
			events: func(c *lobClock) []any {
				return []any{
					c.koInsert("2", "a"),
					c.koLocator("2", "a"), c.writeAll(big("q", 10000)),
					c.koLocator("2", ""), c.koLocator("2", ""), c.writeAll(big("r", 12000)),
					c.trim(12000),
					c.koUpdate(`"TAG" = 'b'`, "2", "a"),
				}
			},
			want: map[string]string{"2": big("r", 12000)},
			ops:  map[string][]string{"2": {"insert", "update"}},
		},
		{
			// Rows 1 and 3 have the same TAG, so a WHERE on ID alone must bind
			// to the row with that ID and the rows must not merge.
			name: "inline LOB of two rows with the same other columns",
			events: func(c *lobClock) []any {
				return []any{
					c.koInsert("1", "a"), c.koInsert("3", "a"),
					c.koUpdate(`"DOC" = 'one'`, "1", ""),
					c.koUpdate(`"DOC" = 'three'`, "3", "a"),
					c.koUpdate(`"TAG" = 'b'`, "1", "a"),
					c.koUpdate(`"TAG" = 'b'`, "3", "a"),
				}
			},
			want: map[string]string{"1": "one", "3": "three"},
			ops:  map[string][]string{"1": {"insert", "update"}, "3": {"insert", "update"}},
		},
		{
			name: "locator LOB of two rows with the same other columns",
			events: func(c *lobClock) []any {
				return []any{
					c.koInsert("1", "a"), c.koInsert("3", "a"),
					c.koUpdate(`"TAG" = 'b'`, "1", "a"),
					c.koLocator("1", ""), c.writeAll(big("x", 5000)), c.trim(5000),
					c.koLocator("3", "a"), c.writeAll(big("y", 6000)), c.trim(6000),
				}
			},
			want: map[string]string{"1": big("x", 5000), "3": big("y", 6000)},
			ops:  map[string][]string{"1": {"insert", "update"}, "3": {"insert"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := &lobClock{}
			byID := lobValuesAllMsgs(t, lobSeq(test.events(c)...)...)
			require.Len(t, byID, len(test.want), "a row must not split or merge: %v", byID)
			for id, want := range test.want {
				inserts := lobValuesInserts(byID[id])
				require.Len(t, inserts, 1, "row %s", id)
				assertLOBDoc(t, want, inserts[0])
				var ops []string
				for _, m := range byID[id] {
					ops = append(ops, m.op)
				}
				assert.Equal(t, test.ops[id], ops, "row %s", id)
			}
		})
	}
}
