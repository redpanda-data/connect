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

func (c *lobClock) write(data string, offset int) *sqlredo.RedoEvent {
	return c.at(lobWriteEv(0, "tx", data, offset))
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

// The shorter rewrite of a large value has its first LOB_WRITE at offset 1023,
// not 1: Oracle writes the chunks of a LOB in no fixed order. The other rewrite
// shapes (patch, append, trim, EMPTY_CLOB(), rewrites after a NULL) are recorded
// in testdata/lob_scenarios.
func TestLOBValuesRewriteShapes(t *testing.T) {
	oldBig, newBig := strings.Repeat("A", 12000), strings.Repeat("B", 6000)
	events := lobSeq(lobTx(sqlredo.OpInsert, lobValuesInsert), lobLocator(), lobWriteChunks(oldBig, lobRS(3, 0x11d9c, 0x18c)),
		lobLocator(), lobWriteChunks(newBig, lobRS(3, 0x11dd2, 0x2c)), lobTx(sqlredo.OpLobTrim, lobValuesTrim(len(newBig))))
	assertLOBDoc(t, newBig, lobLastDoc(t, events...))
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
// The cases that Oracle emits as written here are recorded in
// testdata/lob_scenarios. These two are redo orders and a savepoint rollback
// shape that the recordings do not show.
func TestLOBValuesOtherRowsInTransaction(t *testing.T) {
	tests := []struct {
		name       string
		events     []*sqlredo.RedoEvent
		wantDocs   map[string]any
		wantNoDoc  []string
		wantUpdate []string // rows whose only message must be an UPDATE
	}{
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

// One UPDATE sets an inline value and the TAG, and a large value follows. The
// redo after the tag change is keyed by the new TAG. Oracle splits such an
// UPDATE into two in the recordings (testdata/lob_scenarios), so the shape
// stays hand-built. The other cases of a TAG that changes between two
// operations on the LOB are recorded.
func TestLOBValuesIdentityChanges(t *testing.T) {
	final := strings.Repeat("S", 7000)
	runLOBScenarios(t, []lobScenario{{
		name: "inserted, one UPDATE sets an inline value and the TAG, then large rewrite",
		want: final,
		events: func(c *lobClock) []any {
			return append(c.oldValue(true),
				c.update(lobValuesKeyed(`"DOC" = '`+strings.Repeat("m", 200)+`', "TAG" = 'm'`, "t")),
				c.update(lobValuesKeyed(`"DOC" = EMPTY_CLOB()`, "m")),
				c.locator("m"), c.write(final[:3500], 1), c.write(final[3500:], 3501))
		},
	}})
}

// An inline value set by an UPDATE is the base of the writes that follow it.
// When a write changes it without growing it past the in-row limit, Oracle logs
// the whole new value in an UPDATE (recorded in testdata/lob_scenarios). These
// cases keep the shapes it does not emit for a value inside the limit: a
// LOB_WRITE inside the inline value, and a LOB_WRITE with no inline value in
// the transaction, where the base is not in the redo and is padded (a
// documented limitation).
func TestLOBValuesWriteAfterInlineValue(t *testing.T) {
	const (
		tail  = "TAILTAILTAILTAILTAILTAILTAILTAIL"
		first = len(lobValuesInline30) + 1
	)
	inlineUpdate := func(c *lobClock) *sqlredo.RedoEvent {
		return c.update(lobValuesKeyed(`"DOC" = '`+lobValuesInline30+`'`, "t"))
	}
	var tests []lobScenario
	tests = append(tests, bothRows(lobScenario{name: "write inside the inline value", want: lobValuesInline30[:10] + "XXXXX" + lobValuesInline30[15:]},
		func(c *lobClock, inserted bool) []any {
			return append(c.oldValue(inserted), inlineUpdate(c), c.locator("t"), c.write("XXXXX", 11))
		})...)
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

// A committed row is rewritten in a transaction that starts with an unrelated
// INSERT (row 99). The INSERT must not change which row the UPDATEs and locators
// belong to. The recorded INSERT of a row with a value is an INSERT of
// EMPTY_CLOB() and an UPDATE, so the hand-built INSERT with the value stays
// here. The transactions without the INSERT are recorded in testdata/lob_scenarios.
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
		for _, withInsert := range []bool{true} {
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
