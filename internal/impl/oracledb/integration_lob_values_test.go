// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// lvClob returns a deterministic CLOB of exactly n bytes, prefixed with tag so
// a wrong value is recognisable. A negative n means SQL NULL.
func lvClob(tag string, n int) *string {
	if n < 0 {
		return nil
	}
	var sb strings.Builder
	sb.WriteString(tag + "|")
	for i := 0; sb.Len() < n; i++ {
		sb.WriteByte("abcdefghijklmnopqrstuvwxyz0123456789"[(i*7+len(tag))%36])
	}
	s := sb.String()[:n]
	return &s
}

// lvBlob returns a deterministic BLOB of n bytes that includes zero and high
// bytes. A negative n means SQL NULL.
func lvBlob(seed, n int) []byte {
	if n < 0 {
		return nil
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(seed*31 + i*7 + i/251)
	}
	return b
}

// lvStep is one statement of a scenario transaction: an INSERT or a LOB-only
// UPDATE of row id, writing clob (nil = NULL).
type lvStep struct {
	insert bool
	id     int64
	clob   *string
	// tagOnly updates the non-LOB column TAG of row id instead of the CLOB.
	tagOnly bool
	// sql is a raw statement or PL/SQL block run instead of the INSERT or
	// UPDATE, with $T replaced by the table name and :1 bound to id. clob is
	// then the value the row must hold afterwards (pointer to "" = EMPTY_CLOB()).
	sql string
	// tag is the TAG an INSERT step sets. Empty means "t". tagNull sets TAG to
	// SQL NULL instead.
	tag     string
	tagNull bool
	// set lists nullable columns (n1..n4) an INSERT sets to the literal 'x'.
	// The others stay NULL, so the redo's WHERE clauses read "NK" IS NULL.
	set []string
	// deleted marks a sql step that deletes row id. The row is then not expected
	// in the database, and the last operation delivered for it must be a delete.
	deleted bool
	// moveTo, when non-zero, makes the step "UPDATE $T SET id = moveTo WHERE id
	// = id": the row changes its primary key. The row's expected value then
	// belongs to moveTo, and id is free for a later INSERT.
	moveTo int64
	// noWrite marks a sql step that does not write the CLOB (it changes another
	// column). clob is then the value the row holds.
	noWrite bool
}

// lvLocate opens a locator on the CLOB of the row :1 for a PL/SQL block that
// patches it in place. lvPatch builds such a block.
const lvLocate = `DECLARE l CLOB; BEGIN SELECT clobcol INTO l FROM $T WHERE id = :1 FOR UPDATE; `

func lvPatch(stmt string) string { return lvLocate + stmt + ` END;` }

// lvNullSet returns the columns of n1..n4 that row k (1..15) sets: the binary
// digits of k, so rows 1..10 each have a different pattern of NULLs.
func lvNullSet(k int) []string {
	var set []string
	for bit := range 4 {
		if k&(1<<bit) != 0 {
			set = append(set, fmt.Sprintf("n%d", bit+1))
		}
	}
	return set
}

// lvNullRows returns the steps of one transaction that insert ten rows,
// ids first..first+9, each with a 20000 character CLOB and a different set of
// n1..n4 set. A locator does not capture a column that reads IS NULL, so each
// pattern gives the locator a different set of key columns.
func lvNullRows(first int64) []lvStep {
	steps := make([]lvStep, 10)
	for k := range steps {
		id := first + int64(k)
		steps[k] = lvStep{insert: true, id: id, clob: lvClob(fmt.Sprintf("n%d", id), 20000), set: lvNullSet(k + 1)}
	}
	return steps
}

// lvScenario is a list of transactions. The expected final value of every id
// is the clob of the last step writing it.
type lvScenario struct {
	name string
	txns [][]lvStep
}

func lvScenarios() []lvScenario {
	var (
		big30   = *lvClob("p30", 20000)
		big32   = *lvClob("p32", 30000)
		big33   = *lvClob("p33", 20000)
		big35   = *lvClob("p35", 20000)
		big36   = *lvClob("p36", 20000)
		big37   = *lvClob("p37", 20000)
		small31 = *lvClob("p31", 300)
		patch   = lvPatch(`DBMS_LOB.WRITE(l, 2, 1, 'XX');`)
		trim100 = lvPatch(`DBMS_LOB.TRIM(l, 100);`)
	)
	var (
		nullTrims = lvNullRows(110)
		nullDrops = lvNullRows(120)
	)
	for _, ins := range slices.Clone(nullTrims) {
		nullTrims = append(nullTrims,
			lvStep{id: ins.id, tagOnly: true},
			lvStep{id: ins.id, sql: trim100, clob: new((*ins.clob)[:100])},
		)
	}
	nullDrops = append(nullDrops,
		lvStep{id: 128, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
		lvStep{id: 129, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
	)
	return append([]lvScenario{
		// Same txn: rewrite to a longer LOB.
		{"control insert large then update longer", [][]lvStep{{{insert: true, id: 2, clob: lvClob("c2a", 9000)}, {insert: false, id: 2, clob: lvClob("c2b", 30000)}}}},
		// Two txns: a committed row is rewritten, alone in its txn, to a value of the same length.
		{"committed row update large then large", [][]lvStep{
			{{insert: true, id: 60, clob: lvClob("c60a", 5000)}},
			{{insert: false, id: 60, clob: lvClob("c60b", 5000)}},
		}},
		// Same txn: small inline value then large out-of-row value.
		{"insert small then update large", [][]lvStep{{{insert: true, id: 10, clob: lvClob("s10a", 437)}, {insert: false, id: 10, clob: lvClob("s10b", 22591)}}}},
		// Same txn: NULL then large.
		{"insert null then update large", [][]lvStep{{{insert: true, id: 11, clob: nil}, {insert: false, id: 11, clob: lvClob("s11b", 3990)}}}},
		// Same txn: large then SHORTER large.
		{"insert large then update shorter large", [][]lvStep{{{insert: true, id: 12, clob: lvClob("s12a", 39845)}, {insert: false, id: 12, clob: lvClob("s12b", 3998)}}}},
		// Interleaved updates of two rows' LOBs in one transaction.
		{"two rows interleaved updates", [][]lvStep{{
			{insert: true, id: 16, clob: lvClob("s16a", 12000)},
			{insert: true, id: 17, clob: lvClob("s17a", 15000)},
			{insert: false, id: 16, clob: lvClob("s16b", 5000)},
			{insert: false, id: 17, clob: lvClob("s17b", 6000)},
		}}},
		// Transactions that insert a new row B and rewrite the CLOB of a committed row A:
		// B large.
		{"txn inserts large B and rewrites committed A", [][]lvStep{
			{{insert: true, id: 20, clob: lvClob("a20", 20000)}},
			{{insert: true, id: 21, clob: lvClob("b21", 25000)}, {insert: false, id: 20, clob: lvClob("a20n", 30000)}},
		}},
		// B NULL.
		{"txn inserts null B and rewrites committed A", [][]lvStep{
			{{insert: true, id: 22, clob: lvClob("a22", 20000)}},
			{{insert: true, id: 23, clob: nil}, {insert: false, id: 22, clob: lvClob("a22n", 30000)}},
		}},
		// B small inline.
		{"txn inserts small B and rewrites committed A", [][]lvStep{
			{{insert: true, id: 24, clob: lvClob("a24", 20000)}},
			{{insert: true, id: 25, clob: lvClob("b25", 500)}, {insert: false, id: 24, clob: lvClob("a24n", 30000)}},
		}},
		// Rewrite the CLOBs of two committed rows, no insert.
		{"txn rewrites two committed rows", [][]lvStep{
			{{insert: true, id: 26, clob: lvClob("a26", 20000)}, {insert: true, id: 27, clob: lvClob("a27", 21000)}},
			{{insert: false, id: 26, clob: lvClob("a26n", 30000)}, {insert: false, id: 27, clob: lvClob("a27n", 32000)}},
		}},
		// Update a non-LOB column of B and rewrite the CLOB of a different committed row A.
		{"txn updates tag of B and rewrites committed A", [][]lvStep{
			{{insert: true, id: 28, clob: lvClob("a28", 20000)}, {insert: true, id: 29, clob: lvClob("b29", 22000)}},
			{{insert: false, id: 29, tagOnly: true}, {insert: false, id: 28, clob: lvClob("a28n", 30000)}},
		}},

		// A patch at offset 1 of a value written earlier in the transaction
		// replaces its first two characters and keeps the rest.
		{"insert large then patch at offset 1", [][]lvStep{{{insert: true, id: 30, clob: &big30}, {id: 30, sql: patch, clob: new("XX" + big30[2:])}}}},
		{"insert small then patch at offset 1", [][]lvStep{{{insert: true, id: 31, clob: &small31}, {id: 31, sql: patch, clob: new("XX" + small31[2:])}}}},
		{"committed row update large then patch at offset 1", [][]lvStep{
			{{insert: true, id: 32, clob: lvClob("p32a", 9000)}},
			{{insert: false, id: 32, clob: &big32}, {id: 32, sql: patch, clob: new("XX" + big32[2:])}},
		}},
		// A write at a later offset or past the end keeps the earlier value.
		{"insert large then patch at offset 11", [][]lvStep{{{insert: true, id: 33, clob: &big33}, {id: 33, sql: lvPatch(`DBMS_LOB.WRITE(l, 2, 11, 'XX');`), clob: new(big33[:10] + "XX" + big33[12:])}}}},
		{"insert large then writeappend", [][]lvStep{{{insert: true, id: 34, clob: lvClob("p34", 20000)}, {id: 34, sql: lvPatch(`DBMS_LOB.WRITEAPPEND(l, 5, 'ZZZZZ');`), clob: new(*lvClob("p34", 20000) + "ZZZZZ")}}}},
		// A later inline, NULL or empty value, or a trim, replaces an earlier
		// out-of-row value.
		{"insert large then update small", [][]lvStep{{{insert: true, id: 35, clob: &big35}, {insert: false, id: 35, clob: lvClob("p35b", 300)}}}},
		{"committed row update large then small", [][]lvStep{
			{{insert: true, id: 36, clob: lvClob("p36a", 9000)}},
			{{insert: false, id: 36, clob: &big36}, {insert: false, id: 36, clob: lvClob("p36b", 300)}},
		}},
		{"committed row update large then null", [][]lvStep{
			{{insert: true, id: 37, clob: lvClob("p37a", 9000)}},
			{{insert: false, id: 37, clob: &big37}, {insert: false, id: 37, clob: nil}},
		}},
		// A shorter large value over a large one. Oracle writes the chunks in no
		// fixed order, so the first is often not the one at offset 1.
		{"insert large then update half as long", [][]lvStep{{{insert: true, id: 43, clob: lvClob("p43a", 12000)}, {insert: false, id: 43, clob: lvClob("p43b", 6000)}}}},
		// EMPTY_CLOB() leaves a CLOB of length 0, so the expected value is ""
		// and not NULL.
		{"control insert empty_clob", [][]lvStep{{{id: 38, sql: `INSERT INTO $T (id, tag, clobcol) VALUES (:1, 't', EMPTY_CLOB())`, clob: new("")}}}},
		{"insert large then update empty_clob", [][]lvStep{{{insert: true, id: 39, clob: lvClob("p39", 20000)}, {id: 39, sql: `UPDATE $T SET clobcol = EMPTY_CLOB() WHERE id = :1`, clob: new("")}}}},
		{"insert large then trim", [][]lvStep{{{insert: true, id: 40, clob: lvClob("p40", 20000)}, lvTrim(40, lvClob("p40", 20000), 100)}}},
		// Large to NULL, and large to small to large.
		{"insert large then update null", [][]lvStep{{{insert: true, id: 41, clob: lvClob("p41", 20000)}, {insert: false, id: 41, clob: nil}}}},
		{"insert large then small then large", [][]lvStep{{
			{insert: true, id: 42, clob: lvClob("p42a", 20000)},
			{insert: false, id: 42, clob: lvClob("p42b", 300)},
			{insert: false, id: 42, clob: lvClob("p42c", 9000)},
		}}},

		// The CLOB is written out of row, then set inline or to NULL, and another
		// column of the row is updated. The update of the other column must not
		// bring the large value back.
		{"committed row update large then small then tag", [][]lvStep{
			{{insert: true, id: 50, clob: lvClob("p50a", 9000)}},
			{{insert: false, id: 50, clob: lvClob("p50b", 20000)}, {insert: false, id: 50, clob: lvClob("p50c", 300)}, {insert: false, id: 50, tagOnly: true}},
		}},
		{"committed row update large then tag then small", [][]lvStep{
			{{insert: true, id: 51, clob: lvClob("p51a", 9000)}},
			{{insert: false, id: 51, clob: lvClob("p51b", 20000)}, {insert: false, id: 51, tagOnly: true}, {insert: false, id: 51, clob: lvClob("p51c", 300)}},
		}},
		{"insert large then small then tag", [][]lvStep{{
			{insert: true, id: 52, clob: lvClob("p52a", 20000)}, {insert: false, id: 52, clob: lvClob("p52b", 300)}, {insert: false, id: 52, tagOnly: true},
		}}},
		{"committed row update large then null then tag", [][]lvStep{
			{{insert: true, id: 53, clob: lvClob("p53a", 9000)}},
			{{insert: false, id: 53, clob: lvClob("p53b", 20000)}, {insert: false, id: 53, clob: nil}, {insert: false, id: 53, tagOnly: true}},
		}},

		// A large value, then NULL, then a shorter large value. The new value is a
		// new LOB, so no LOB_TRIM follows it and the tail of the first must not remain.
		{"committed row update large then null then shorter large", [][]lvStep{
			{{insert: true, id: 70, clob: lvClob("p70a", 9000)}},
			{{insert: false, id: 70, clob: lvClob("p70b", 15000)}, {insert: false, id: 70, clob: nil}, {insert: false, id: 70, clob: lvClob("p70c", 7000)}},
		}},
		{"insert large then null then shorter large", [][]lvStep{{
			{insert: true, id: 71, clob: lvClob("p71a", 15000)}, {insert: false, id: 71, clob: nil}, {insert: false, id: 71, clob: lvClob("p71b", 7000)},
		}}},

		// A change of TAG between two operations on the LOB. The locator of the
		// later operation carries the new TAG, and must still reach the same row.
		{"insert large then tag then trim", [][]lvStep{{
			{insert: true, id: 72, clob: lvClob("p72", 20000)},
			{insert: false, id: 72, tagOnly: true},
			lvTrim(72, lvClob("p72", 20000), 100),
		}}},
		{"committed row large then tag then trim", [][]lvStep{
			{{insert: true, id: 73, clob: lvClob("p73a", 9000)}},
			{
				{insert: false, id: 73, clob: lvClob("p73b", 20000)},
				{insert: false, id: 73, tagOnly: true},
				lvTrim(73, lvClob("p73b", 20000), 100),
			},
		}},
		{"insert large then tag then writeappend", [][]lvStep{{
			{insert: true, id: 74, clob: lvClob("p74", 20000)},
			{insert: false, id: 74, tagOnly: true},
			{id: 74, sql: lvPatch(`DBMS_LOB.WRITEAPPEND(l, 5, 'ZZZZZ');`), clob: new(*lvClob("p74", 20000) + "ZZZZZ")},
		}}},
		{"insert large then tag then update shorter", [][]lvStep{{
			{insert: true, id: 75, clob: lvClob("p75a", 20000)}, {insert: false, id: 75, tagOnly: true}, {insert: false, id: 75, clob: lvClob("p75b", 6000)},
		}}},

		// The redo after a tag change is keyed by the new TAG: a NULL update, an
		// EMPTY_CLOB() update and a new locator. The shorter value is the last
		// one written and no later update may deliver an empty CLOB.
		{"insert large then tag then null then shorter large", [][]lvStep{{
			{insert: true, id: 76, clob: lvClob("p76a", 20000)}, {insert: false, id: 76, tagOnly: true}, {insert: false, id: 76, clob: nil}, {insert: false, id: 76, clob: lvClob("p76b", 7000)},
		}}},
		// One UPDATE sets a small CLOB and changes the TAG, then a large value follows.
		{"insert large then small with tag then large", [][]lvStep{{
			{insert: true, id: 77, clob: lvClob("p77a", 20000)},
			{id: 77, sql: `UPDATE $T SET clobcol = '` + *lvClob("p77b", 200) + `', tag = 'm' WHERE id = :1`, clob: lvClob("p77b", 200)},
			{insert: false, id: 77, clob: lvClob("p77c", 7000)},
		}}},
		// The TAG changes away and back between two rewrites. The tag-only sql
		// steps hold the value the row has at that point.
		{"insert large then tag then rewrite then tag back then rewrite", [][]lvStep{{
			{insert: true, id: 78, clob: lvClob("p78a", 20000)},
			{id: 78, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p78a", 20000)},
			{insert: false, id: 78, clob: lvClob("p78b", 6000)},
			{id: 78, sql: `UPDATE $T SET tag = 'b' WHERE id = :1`, clob: lvClob("p78b", 6000)},
			{insert: false, id: 78, clob: lvClob("p78c", 5000)},
			{id: 78, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p78c", 5000)},
			{insert: false, id: 78, clob: lvClob("p78d", 9000)},
		}}},

		// A locator column going to or from NULL. The locator renders a NULL TAG
		// as "TAG" IS NULL, so the locators before and after the change must
		// still reach one row.
		{"insert large null tag then tag then trim", [][]lvStep{{
			{insert: true, id: 80, tagNull: true, clob: lvClob("p80", 20000)},
			{id: 80, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p80", 20000)},
			{id: 80, sql: trim100, clob: new((*lvClob("p80", 20000))[:100])},
		}}},
		{"insert large then null tag then writeappend", [][]lvStep{{
			{insert: true, id: 81, clob: lvClob("p81", 20000)},
			{id: 81, sql: `UPDATE $T SET tag = NULL WHERE id = :1`, clob: lvClob("p81", 20000)},
			{id: 81, sql: lvPatch(`DBMS_LOB.WRITEAPPEND(l, 5, 'ZZZZZ');`), clob: new(*lvClob("p81", 20000) + "ZZZZZ")},
		}}},
		{"committed null tag row large then tag then trim", [][]lvStep{
			{{insert: true, id: 82, tagNull: true, clob: lvClob("p82a", 9000)}},
			{
				{insert: false, id: 82, clob: lvClob("p82b", 20000)},
				{id: 82, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p82b", 20000)},
				lvTrim(82, lvClob("p82b", 20000), 5000),
			},
		}},

		// DBMS_LOB.TRIM of a value set inline earlier in the transaction: the redo
		// is a locator and LOB_TRIM with no LOB_WRITE.
		{"insert large then small then trim", [][]lvStep{{
			{insert: true, id: 83, clob: lvClob("p83a", 20000)},
			{insert: false, id: 83, clob: lvClob("p83b", 300)},
			{id: 83, sql: trim100, clob: new((*lvClob("p83b", 300))[:100])},
		}}},
		{"committed row large then small then trim", [][]lvStep{
			{{insert: true, id: 84, clob: lvClob("p84a", 9000)}},
			{
				{insert: false, id: 84, clob: lvClob("p84b", 20000)},
				{insert: false, id: 84, clob: lvClob("p84c", 300)},
				{id: 84, sql: trim100, clob: new((*lvClob("p84c", 300))[:100])},
			},
		}},

		// Inline LOB-only UPDATEs under an intermediate TAG, with the TAG changed
		// away and back. The last inline value is the one the row holds.
		{"insert small then tag then small then tag back then small", [][]lvStep{{
			{insert: true, id: 85, tag: "i", clob: lvClob("p85a", 300)},
			{id: 85, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p85a", 300)},
			{insert: false, id: 85, clob: lvClob("p85b", 200)},
			{id: 85, sql: `UPDATE $T SET tag = 'i' WHERE id = :1`, clob: lvClob("p85b", 200)},
			{insert: false, id: 85, clob: lvClob("p85c", 100)},
		}}},
		{"insert small then tag then empty_clob then tag back then small", [][]lvStep{{
			{insert: true, id: 86, tag: "i", clob: lvClob("p86a", 300)},
			{id: 86, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p86a", 300)},
			{id: 86, sql: `UPDATE $T SET clobcol = EMPTY_CLOB() WHERE id = :1`, clob: new("")},
			{id: 86, sql: `UPDATE $T SET tag = 'i' WHERE id = :1`, clob: new("")},
			{insert: false, id: 86, clob: lvClob("p86b", 100)},
		}}},

		// One transaction inserts ten rows with a 20000 character CLOB and a
		// different pattern of NULLs over n1..n4. Each pattern gives the locator
		// a different set of key columns.
		{"txn inserts ten rows with different null patterns", [][]lvStep{lvNullRows(100)}},
		// The same, then each row's TAG is updated and its CLOB trimmed through a
		// locator that carries the new TAG.
		{"txn inserts ten rows with different null patterns then tags and trims", [][]lvStep{nullTrims}},
		// The same, then the last two rows are deleted.
		{"txn inserts ten rows with different null patterns then deletes two", [][]lvStep{nullDrops}},

		// A committed row is rewritten large, NULL, then shorter large, and its
		// TAG is updated last. The shorter value is a new LOB, with no LOB_TRIM.
		{"committed row large then null then shorter large then tag", [][]lvStep{
			{{insert: true, id: 140, clob: lvClob("p140a", 9000)}},
			{
				{insert: false, id: 140, clob: lvClob("p140b", 15000)},
				{insert: false, id: 140, clob: nil},
				{insert: false, id: 140, clob: lvClob("p140c", 7000)},
				{insert: false, id: 140, tagOnly: true},
			},
		}},
		// A committed row is rewritten large, then inline, then trimmed before
		// and after a TAG change. The trims apply to the inline value.
		{"committed row large then small then trim then tag then trim", [][]lvStep{
			{{insert: true, id: 141, clob: lvClob("p141a", 9000)}},
			{
				{insert: false, id: 141, clob: lvClob("p141b", 20000)},
				{insert: false, id: 141, clob: lvClob("p141c", 300)},
				{id: 141, sql: trim100, clob: new((*lvClob("p141c", 300))[:100])},
				{insert: false, id: 141, tagOnly: true},
				lvTrim(141, lvClob("p141c", 300), 50),
			},
		}},
		// A row is inserted large, deleted and inserted again under the same id
		// with a shorter value. The deleted row's tail must not reach the new row.
		{"insert large then delete then insert shorter", [][]lvStep{{
			{insert: true, id: 142, clob: lvClob("p142a", 20000)},
			{id: 142, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
			{insert: true, id: 142, clob: lvClob("p142b", 7000)},
		}}},
		// A key moves away and is reused in the same transaction: A's id is
		// updated and B is inserted under A's old id. Each row must keep its own
		// value: A's must not be lost and B must not inherit A's tail.
		{"insert large A, move its key, insert large B under the old key", [][]lvStep{{
			{insert: true, id: 150, clob: lvClob("p150a", 20000)},
			{id: 150, moveTo: 151},
			{insert: true, id: 150, clob: lvClob("p150b", 15000)},
		}}},
		{"insert large A, move its key, insert small B under the old key", [][]lvStep{{
			{insert: true, id: 152, clob: lvClob("p152a", 20000)},
			{id: 152, moveTo: 153},
			{insert: true, id: 152, clob: lvClob("p152b", 50)},
		}}},
		{"committed A rewritten large, key moved, large B under the old key", [][]lvStep{
			{{insert: true, id: 154, clob: lvClob("p154a", 9000)}},
			{
				{insert: false, id: 154, clob: lvClob("p154c", 20000)},
				{id: 154, moveTo: 155},
				{insert: true, id: 154, clob: lvClob("p154b", 15000)},
			},
		}},
		{"committed A rewritten large, key moved, small B under the old key", [][]lvStep{
			{{insert: true, id: 156, clob: lvClob("p156a", 9000)}},
			{
				{insert: false, id: 156, clob: lvClob("p156c", 20000)},
				{id: 156, moveTo: 157},
				{insert: true, id: 156, clob: lvClob("p156b", 50)},
			},
		}},
		// The key is reused twice: A moves away, B takes the key and moves away,
		// C takes it.
		{"key reused twice in one transaction", [][]lvStep{{
			{insert: true, id: 158, clob: lvClob("p158a", 20000)},
			{id: 158, moveTo: 159},
			{insert: true, id: 158, clob: lvClob("p158b", 15000)},
			{id: 158, moveTo: 160},
			{insert: true, id: 158, clob: lvClob("p158c", 12000)},
		}}},
	}, append(lvRekeyScenarios(), lvRandomFindings()...)...)
}

// lvTrim is a step that trims the CLOB of the row now at id to n characters.
// full is the value the row holds before.
func lvTrim(id int64, full *string, n int) lvStep {
	return lvStep{id: id, sql: lvPatch(fmt.Sprintf(`DBMS_LOB.TRIM(l, %d);`, n)), clob: new((*full)[:n])}
}

// lvRekeyScenarios move rows onto keys other rows left, or reuse a key, in one
// transaction, then rewrite or trim the rows to different lengths. A and B hold
// large CLOBs and, when trimmed, are cut to 300 and 200. A scenario uses the ids
// x and x+1 (of A and B) and x+2 (where A moves to, or the temporary id of a
// swap).
func lvRekeyScenarios() []lvScenario {
	var out []lvScenario
	suffixOf := func(trim bool) string {
		if trim {
			return " then both trimmed to different lengths"
		}
		return " without trims"
	}
	for _, trim := range []bool{true, false} {
		// trims appends the trims of A and B, at idA and idB, when wanted.
		trims := func(txn []lvStep, idA, idB int64, a, b *string) []lvStep {
			if !trim {
				return txn
			}
			return append(txn, lvTrim(idA, a, 300), lvTrim(idB, b, 200))
		}
		// A ends at x+2, B at x.
		x := int64(173)
		if trim {
			x = 170
		}
		a, b := lvClob(fmt.Sprintf("rk%da", x), 20000), lvClob(fmt.Sprintf("rk%db", x), 15000)
		out = append(out, lvScenario{"inserted A moved, B updated onto A's old id" + suffixOf(trim), [][]lvStep{trims([]lvStep{
			{insert: true, id: x, clob: a},
			{insert: true, id: x + 1, clob: b},
			{id: x, moveTo: x + 2},
			{id: x + 1, moveTo: x},
		}, x+2, x, a, b)}})

		// A ends at x+1, B at x.
		x = 179
		if trim {
			x = 176
		}
		a, b = lvClob(fmt.Sprintf("rk%da", x), 20000), lvClob(fmt.Sprintf("rk%db", x), 15000)
		out = append(out, lvScenario{"primary keys of inserted rows swapped" + suffixOf(trim), [][]lvStep{trims([]lvStep{
			{insert: true, id: x, clob: a},
			{insert: true, id: x + 1, clob: b},
			{id: x, moveTo: x + 2},
			{id: x + 1, moveTo: x},
			{id: x + 2, moveTo: x + 1},
		}, x+1, x, a, b)}})
	}

	// B's value must not reach A when A returns to its key.
	a, b := lvClob("rk182a", 20000), lvClob("rk182b", 15000)
	out = append(out, lvScenario{"inserted A moved, B inserted under its id and deleted, A moved back and trimmed", [][]lvStep{{
		{insert: true, id: 182, clob: a},
		{id: 182, moveTo: 183},
		{insert: true, id: 182, clob: b},
		{id: 182, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
		{id: 183, moveTo: 182},
		lvTrim(182, a, 100),
	}}})

	// Committed rows, each rewritten large in the transaction that moves the keys.
	for _, swap := range []bool{false, true} {
		for _, trim := range []bool{true, false} {
			x := map[[2]bool]int64{{false, true}: 184, {true, true}: 187, {false, false}: 190, {true, false}: 193}[[2]bool{swap, trim}]
			a0, b0 := lvClob(fmt.Sprintf("rk%da0", x), 9000), lvClob(fmt.Sprintf("rk%db0", x), 9000)
			a, b := lvClob(fmt.Sprintf("rk%da", x), 20000), lvClob(fmt.Sprintf("rk%db", x), 15000)
			txn := []lvStep{{id: x, clob: a}, {id: x + 1, clob: b}, {id: x, moveTo: x + 2}, {id: x + 1, moveTo: x}}
			name, endA := "committed A and B rewritten, A moved, B updated onto A's old id", x+2
			if swap {
				txn = append(txn, lvStep{id: x + 2, moveTo: x + 1})
				name, endA = "committed A and B rewritten, primary keys swapped", x+1
			}
			if trim {
				txn = append(txn, lvTrim(endA, a, 300), lvTrim(x, b, 200))
			}
			out = append(out, lvScenario{name + suffixOf(trim), [][]lvStep{
				{{insert: true, id: x, clob: a0}, {insert: true, id: x + 1, clob: b0}},
				txn,
			}})
		}
	}

	// Inserted rows moved and reused, then rewritten shorter or trimmed.
	var (
		a200, b200 = lvClob("rv200a", 20000), lvClob("rv200b", 15000)
		b200n      = lvClob("rv200c", 7000)
		a220, b220 = lvClob("rv220a", 20000), lvClob("rv220b", 15000)
		c220       = lvClob("rv220c", 12000)
		a230, b230 = lvClob("rv230a", 20000), lvClob("rv230b", 15000)
	)
	out = append(out,
		lvScenario{"inserted A moved, B updated onto A's old id and rewritten shorter", [][]lvStep{{
			{insert: true, id: 200, clob: a200},
			{insert: true, id: 201, clob: b200},
			{id: 200, moveTo: 202},
			{id: 201, moveTo: 200},
			{insert: false, id: 200, clob: b200n},
		}}},
		lvScenario{"primary keys of three inserted rows rotated then trimmed", [][]lvStep{{
			{insert: true, id: 220, clob: a220},
			{insert: true, id: 221, clob: b220},
			{insert: true, id: 222, clob: c220},
			{id: 222, moveTo: 223},
			{id: 221, moveTo: 222},
			{id: 220, moveTo: 221},
			{id: 223, moveTo: 220},
			lvTrim(221, a220, 100),
			lvTrim(222, b220, 200),
			lvTrim(220, c220, 300),
		}}},
		lvScenario{"inserted A moved away, B inserted under its id and moved on, A moved back then trimmed", [][]lvStep{{
			{insert: true, id: 230, clob: a230},
			{id: 230, moveTo: 231},
			{insert: true, id: 230, clob: b230},
			{id: 230, moveTo: 232},
			{id: 231, moveTo: 230},
			lvTrim(230, a230, 100),
			lvTrim(232, b230, 200),
		}}},
	)
	return out
}

type lvEvent struct {
	seq     int // order of delivery over the variant
	op      string
	clob    *string
	hasClob bool // the message carried a CLOBCOL key (UPDATEs of other columns do not)
}

// lvVariant is a CLOB storage variant of the test table.
type lvVariant struct {
	name string
	// table is the name of the test table, unique per variant on the shared database.
	table string
	// ddl is appended to the CREATE TABLE statement.
	ddl string
	// cols is an optional list of extra columns, with a leading comma, added
	// to the CLOB table after clobcol.
	cols string
	// prefixInsert makes every transaction start with an INSERT of an unrelated
	// row into the same table (ids from lvPrefixFirstID, never checked).
	prefixInsert bool
	// undone makes every transaction run its next steps with other CLOB values
	// and undo them with ROLLBACK TO SAVEPOINT, before it runs them for real.
	undone bool
}

// lvPrefixFirstID is the first id of the unrelated rows of a prefixInsert variant.
const lvPrefixFirstID = 1_000_000

// runLOBValuesScenarios runs the LOB scenarios, with lob_enabled: true, for
// every storage variant. The LOB in the last message delivered for each id must
// equal what the database holds. Redo differs by storage: SecureFile emits
// LOB_WRITE(s) then LOB_TRIM(N) on UPDATE; BASICFILE emits LOB_TRIM(0) then
// LOB_WRITE(s); BASICFILE with DISABLE STORAGE IN ROW emits no
// SELECT_LOB_LOCATOR, so the locator is inferred.
func runLOBValuesScenarios(t *testing.T, connStr string, db *oracledbtest.TestDB) {
	variants := []lvVariant{
		{name: "securefile", table: "LOBVALUES_SECUREFILE"},
		{name: "basicfile out of row", table: "LOBVALUES_BASICFILE", ddl: " LOB(clobcol) STORE AS BASICFILE (DISABLE STORAGE IN ROW)"},
		{name: "basicfile in row", table: "LOBVALUES_BASICFILE_INROW", ddl: " LOB(clobcol) STORE AS BASICFILE"},
		// DATE, NULL and numeric columns appear in the WHERE clause of the
		// redo of an UPDATE (TO_DATE(...), IS NULL), and so in a row's key.
		{name: "securefile with other columns", table: "LOBVALUES_SECUREFILE_COLS", cols: ", created DATE DEFAULT SYSDATE NOT NULL, note VARCHAR2(20), amount NUMBER DEFAULT 1"},
		// Every transaction starts with an INSERT of an unrelated row, so the
		// transaction also holds an INSERT into the table of the rewritten rows.
		{name: "securefile with an insert in every transaction", table: "LOBVALUES_SECUREFILE_PFX", prefixInsert: true},
		{name: "securefile with undone changes", table: "LOBVALUES_SECUREFILE_UNDO", undone: true},
		{name: "basicfile out of row with undone changes", table: "LOBVALUES_BASICFILE_UNDO", ddl: " LOB(clobcol) STORE AS BASICFILE (DISABLE STORAGE IN ROW)", undone: true},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			runLOBValuesVariant(t, connStr, db, v)
		})
	}
	// The same storage variants for a BLOB column.
	for _, v := range variants {
		if v.cols != "" || v.prefixInsert || v.undone {
			continue // the BLOB runner supports none of these
		}
		bv := lvVariant{name: "blob " + v.name, table: strings.Replace(v.table, "LOBVALUES_", "LOBVALUES_BLOB_", 1), ddl: strings.Replace(v.ddl, "LOB(clobcol)", "LOB(blobcol)", 1)}
		if bv.ddl == "" {
			bv.ddl = " LOB(blobcol) STORE AS SECUREFILE"
		}
		t.Run(bv.name, func(t *testing.T) {
			runBLOBValuesVariant(t, connStr, db, bv)
		})
	}
}

// lvID returns the id of a message's ID column, or -1 when it has none.
func lvID(val any) int64 {
	switch n := val.(type) {
	case float64:
		return int64(n)
	case string:
		id, _ := strconv.ParseInt(n, 10, 64)
		return id
	}
	return -1
}

// lvStartPipeline streams the LOB-enabled changes of table full into consume
// with the redo_volume window strategy, and stops the pipeline at cleanup. Each
// variant has its own checkpoint table.
func lvStartPipeline(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant, full string, consume func(context.Context, service.MessageBatch) error) {
	t.Helper()
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.Schema + `.ckpt_` + v.table + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    window_strategy: redo_volume
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["` + full + `"]
  batching:
    count: 10
    period: 200ms`
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, consume)
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})
}

// lvBlobStep is one statement of a BLOB scenario transaction. A step with sql
// runs that statement or block, with $T replaced by the table name and :1 bound
// to id. The expected value of the BLOB afterwards (nil = NULL) is blob.
type lvBlobStep struct {
	insert bool
	id     int64
	blob   []byte
	sql    string
}

type lvBlobScenario struct {
	name string
	txn  []lvBlobStep
}

func lvBlobScenarios() []lvBlobScenario {
	var (
		big1 = lvBlob(1, 20000)
		big3 = lvBlob(3, 20000)
		big4 = lvBlob(4, 20000)
		big5 = lvBlob(5, 20000)
		big6 = lvBlob(6, 20000)
		big7 = lvBlob(7, 20000)
		loc  = `DECLARE l BLOB; BEGIN SELECT blobcol INTO l FROM $T WHERE id = :1 FOR UPDATE; `
	)
	return []lvBlobScenario{
		{"insert large then update shorter", []lvBlobStep{{insert: true, id: 1, blob: big1}, {id: 1, blob: lvBlob(2, 5000)}}},
		{"insert large then trim", []lvBlobStep{{insert: true, id: 3, blob: big3}, {id: 3, sql: loc + `DBMS_LOB.TRIM(l, 100); END;`, blob: big3[:100]}}},
		{"insert large then patch at offset 1", []lvBlobStep{{insert: true, id: 4, blob: big4}, {id: 4, sql: loc + `DBMS_LOB.WRITE(l, 2, 1, HEXTORAW('FFFE')); END;`, blob: append([]byte{0xff, 0xfe}, big4[2:]...)}}},
		{"insert large then writeappend", []lvBlobStep{{insert: true, id: 5, blob: big5}, {id: 5, sql: loc + `DBMS_LOB.WRITEAPPEND(l, 3, HEXTORAW('0A0B0C')); END;`, blob: append(bytes.Clone(big5), 0x0a, 0x0b, 0x0c)}}},
		{"insert large then update empty_blob", []lvBlobStep{{insert: true, id: 6, blob: big6}, {id: 6, sql: `UPDATE $T SET blobcol = EMPTY_BLOB() WHERE id = :1`, blob: []byte{}}}},
		{"insert large then update null", []lvBlobStep{{insert: true, id: 7, blob: big7}, {id: 7, blob: nil}}},
	}
}

// runBLOBValuesVariant runs the BLOB scenarios, each in its own transaction,
// and checks that the BLOB in the last message delivered for each id equals
// what the database holds.
func runBLOBValuesVariant(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant) {
	ctx := t.Context()
	full := db.Schema + "." + v.table
	t.Logf("Given: BLOB table %s (%s) and a running LOB-enabled CDC pipeline", full, v.name)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, full,
		"CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, tag VARCHAR2(32), blobcol BLOB)"+v.ddl))

	type delivery struct {
		blob []byte // nil = NULL
	}
	var (
		mu     sync.Mutex
		events = map[int64][]delivery{}
	)
	consume := func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if !assert.NoError(t, err) {
				continue
			}
			var row map[string]any
			if !assert.NoError(t, json.Unmarshal(b, &row)) {
				continue
			}
			var id int64 = -1
			var d delivery
			for k, val := range row {
				switch strings.ToUpper(k) {
				case "ID":
					id = lvID(val)
				case "BLOBCOL":
					if str, ok := val.(string); ok {
						raw, err := base64.StdEncoding.DecodeString(str)
						assert.NoError(t, err)
						d.blob = append([]byte{}, raw...)
					}
				}
			}
			events[id] = append(events[id], d)
		}
		return nil
	}

	lvStartPipeline(t, connStr, db, v, full, consume)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	t.Logf("When: the BLOB scenario transactions run against %s", full)
	want := map[int64][]byte{}
	for _, sc := range lvBlobScenarios() {
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		for _, st := range sc.txn {
			switch {
			case st.sql != "":
				_, err = tx.ExecContext(ctx, strings.ReplaceAll(st.sql, "$T", full), st.id)
			case st.insert:
				_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" (id, tag, blobcol) VALUES (:1, :2, :3)", st.id, "t", st.blob)
			default:
				_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET blobcol = :1 WHERE id = :2", st.blob, st.id)
			}
			require.NoError(t, err)
			want[st.id] = st.blob
		}
		require.NoError(t, tx.Commit())
	}

	t.Log("Then: the database holds the expected BLOB values")
	// Check the expected values against the database.
	for id, w := range want {
		var held []byte
		require.NoError(t, db.QueryRowContext(ctx, "SELECT blobcol FROM "+full+" WHERE id = :1", id).Scan(&held), "id %d", id)
		if w == nil {
			assert.Nilf(t, held, "id %d: the database holds a BLOB where the test expects NULL", id)
		} else {
			assert.Truef(t, bytes.Equal(w, held), "id %d: the database holds %d bytes, the test expects %d", id, len(held), len(w))
		}
	}

	last := func(id int64) ([]byte, bool) {
		if evs := events[id]; len(evs) > 0 {
			return evs[len(evs)-1].blob, true
		}
		return nil, false
	}
	same := func(w, g []byte) bool { return (w == nil) == (g == nil) && bytes.Equal(w, g) }
	converged := func() bool {
		mu.Lock()
		defer mu.Unlock()
		for id, w := range want {
			if g, seen := last(id); !seen || !same(w, g) {
				return false
			}
		}
		return true
	}
	t.Log("Then: the last delivered BLOB of every id converges to the expected value")
	if assert.Eventually(t, converged, 90*time.Second, 200*time.Millisecond, "not every row reached its expected value") {
		time.Sleep(3 * time.Second)
	}

	mu.Lock()
	defer mu.Unlock()
	t.Log("Then: each BLOB scenario delivered its expected value")
	for _, sc := range lvBlobScenarios() {
		t.Run(sc.name, func(t *testing.T) {
			id := sc.txn[0].id
			require.NotEmpty(t, events[id], "id %d never delivered", id)
			g, _ := last(id)
			w := want[id]
			if !same(w, g) {
				assert.Failf(t, "wrong BLOB value", "id %d (%d events): want nil=%v len=%d, got nil=%v len=%d", id, len(events[id]), w == nil, len(w), g == nil, len(g))
			}
		})
	}
}

func runLOBValuesVariant(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant) {
	ctx := t.Context()
	full := db.Schema + "." + v.table
	t.Logf("Given: CLOB table %s (%s) and a running LOB-enabled CDC pipeline", full, v.name)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, full,
		"CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, tag VARCHAR2(32), clobcol CLOB, n1 VARCHAR2(8), n2 VARCHAR2(8), n3 VARCHAR2(8), n4 VARCHAR2(8)"+v.cols+")"+v.ddl))

	var (
		mu     sync.Mutex
		events = map[int64][]lvEvent{}
		seq    int
	)
	scenarios := lvScenariosFor(v)
	consume := func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if !assert.NoError(t, err) {
				continue
			}
			var row map[string]any
			if !assert.NoError(t, json.Unmarshal(b, &row)) {
				continue
			}
			var id int64 = -1
			var clob *string
			var hasClob bool
			var tag string
			for k, val := range row {
				switch strings.ToUpper(k) {
				case "TAG":
					tag, _ = val.(string)
				case "ID":
					id = lvID(val)
				case "CLOBCOL":
					hasClob = true
					if s, ok := val.(string); ok {
						clob = &s
					}
				}
			}
			op, _ := msg.MetaGet("operation")
			// An UPDATE that only changes TAG does not touch the CLOB: its
			// CLOBCOL:null is the batcher's padding of absent columns. Only such
			// UPDATEs set these tags, so no real "SET clobcol = NULL" is mistaken
			// for padding.
			if op == "update" && (tag == "" || slices.Contains([]string{"t2", "a", "b", "m", "i"}, tag)) && clob == nil {
				hasClob = false
			}
			// Generated scenarios never set a CLOB to NULL, so a CLOBCOL:null in an
			// UPDATE of theirs is padding (a key move, a TAG change).
			if op == "update" && clob == nil && lvGenerated(id) {
				hasClob = false
			}
			seq++
			events[id] = append(events[id], lvEvent{seq, op, clob, hasClob})
		}
		return nil
	}

	lvStartPipeline(t, connStr, db, v, full, consume)

	// One connection, strictly sequential transactions.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	t.Logf("When: the CLOB scenario transactions run against %s", full)
	// want is the CLOB every surviving row ends with; deleted holds the ids of
	// deleted rows, which must end with a delete event.
	want := map[int64]*string{}
	deleted := map[int64]bool{}
	// A key-change UPDATE carries no CLOB. A row inserted and moved in one
	// transaction has its CLOB delivered by its INSERT, the nth of the old id
	// (movedFrom); a moved committed row has it delivered by an UPDATE.
	type lvMoved struct{ id, nth int64 }
	var (
		movedFrom = map[int64]lvMoved{}
		inserts   = map[int64]int64{}
	)
	// untouched holds the ids of rows that moved in a transaction that did not
	// write their CLOB: no message carries it, and the UPDATE of the new key
	// must carry none.
	untouched := map[int64]bool{}
	// relocated holds the ids of rows that moved in a transaction that wrote
	// their CLOB. See verdict.
	relocated := map[int64]bool{}
	prefixID := int64(lvPrefixFirstID)
	for _, sc := range scenarios {
		for _, txn := range sc.txns {
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			insertedHere := map[int64]bool{}
			// clean holds the ids of rows whose CLOB this transaction has not written.
			clean := map[int64]bool{}
			for id := range want {
				clean[id] = true
			}
			moved := map[int64]bool{}
			if v.prefixInsert {
				// An unrelated row, not part of want and never asserted.
				_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" (id, tag, clobcol) VALUES (:1, 'p', :2)", prefixID, *lvClob("pfx", 50))
				require.NoError(t, err)
				prefixID++
			}
			run := func(st lvStep) {
				var arg any
				if st.clob != nil {
					arg = *st.clob
				}
				switch {
				case st.moveTo != 0:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET id = :1 WHERE id = :2", st.moveTo, st.id)
				case st.sql != "":
					_, err = tx.ExecContext(ctx, strings.ReplaceAll(st.sql, "$T", full), st.id)
				case st.tagOnly:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET tag = :1 WHERE id = :2", "t2", st.id)
				case st.insert:
					var tag any = "t"
					switch {
					case st.tagNull:
						tag = nil
					case st.tag != "":
						tag = st.tag
					}
					cols, lits := "id, tag, clobcol", ":1, :2, :3"
					for _, col := range st.set {
						cols += ", " + col
						lits += ", 'x'"
					}
					_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" ("+cols+") VALUES ("+lits+")", st.id, tag, arg)
				default:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET clobcol = :1 WHERE id = :2", arg, st.id)
				}
				require.NoError(t, err)
			}
			for i, st := range txn {
				if v.undone {
					_, err = tx.ExecContext(ctx, "SAVEPOINT undone")
					require.NoError(t, err)
					for _, next := range txn[i:min(i+1+i%4, len(txn))] {
						if next.clob != nil && next.sql == "" {
							other := strings.Repeat("U", len(*next.clob))
							next.clob = &other
						}
						run(next)
					}
					_, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT undone")
					require.NoError(t, err)
				}
				run(st)
				switch {
				case st.moveTo != 0:
					want[st.moveTo] = want[st.id]
					delete(want, st.id)
					// A row inserted in this transaction, even if it has moved
					// before, has its CLOB delivered by that INSERT. Moving onto an
					// id occupies it again, also one a DELETE emptied.
					origin, inserted := movedFrom[st.id]
					if !inserted && insertedHere[st.id] {
						origin, inserted = lvMoved{st.id, inserts[st.id]}, true
					}
					delete(movedFrom, st.id)
					clean[st.moveTo], moved[st.moveTo] = clean[st.id], true
					delete(clean, st.id)
					delete(moved, st.id)
					insertedHere[st.id] = false
					if inserted {
						movedFrom[st.moveTo] = origin
					} else {
						delete(movedFrom, st.moveTo)
					}
					delete(deleted, st.moveTo)
				case st.deleted:
					delete(want, st.id)
					delete(clean, st.id)
					delete(moved, st.id)
					deleted[st.id] = true
				case !st.tagOnly:
					want[st.id] = st.clob
					if !st.noWrite {
						clean[st.id] = false
					}
					// A row inserted again after a delete is a normal row: it
					// is expected in the database, and its last CLOB is checked.
					if st.insert {
						delete(deleted, st.id)
						delete(movedFrom, st.id)
						inserts[st.id]++
						insertedHere[st.id] = true
					}
				}
			}
			require.NoError(t, tx.Commit())
			// The ids this transaction wrote or moved onto.
			for id, c := range clean {
				if !c {
					untouched[id], relocated[id] = false, false
				}
			}
			for id := range moved {
				untouched[id], relocated[id] = clean[id], !clean[id]
			}
		}
	}

	t.Log("Then: the database holds the expected CLOB values")
	// Check the expected values against the database, so that a wrong
	// expectation fails here and not as a wrong delivery.
	for id, w := range want {
		var length sql.NullInt64
		var val sql.NullString
		require.NoError(t, db.QueryRowContext(ctx, "SELECT DBMS_LOB.GETLENGTH(clobcol), clobcol FROM "+full+" WHERE id = :1", id).Scan(&length, &val), "id %d", id)
		var held *string
		if length.Valid {
			held = &val.String
		}
		assert.Emptyf(t, lvDiff(w, held), "id %d: the database holds a different CLOB than the test expects", id)
	}
	for id := range deleted {
		var rows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+full+" WHERE id = :1", id).Scan(&rows), "id %d", id)
		assert.Zerof(t, rows, "id %d: the row is deleted but the database still holds it", id)
	}

	// Wait until the last CLOB event of every id has the expected value. On a
	// timeout the per-scenario assertions below report what differs.
	lastClob := func(id int64) (got *string, seen bool) {
		for _, e := range events[id] {
			if e.hasClob {
				got, seen = e.clob, true
			}
		}
		return got, seen
	}
	// lastOp is the operation of the last event delivered for id.
	lastOp := func(id int64) string {
		if evs := events[id]; len(evs) > 0 {
			return evs[len(evs)-1].op
		}
		return ""
	}
	// delivered is the CLOB the consumer ends with for id: that of the last
	// message carrying one, or for a row inserted and moved in one transaction,
	// that of its INSERT.
	delivered := func(id int64) (*string, bool) {
		mv, ok := movedFrom[id]
		if !ok {
			return lastClob(id)
		}
		var n int64
		for _, e := range events[mv.id] {
			if e.op != "insert" {
				continue
			}
			if n++; n == mv.nth {
				return e.clob, e.hasClob
			}
		}
		return nil, false
	}
	// verdict is "" when the consumer ends with the expected CLOB for id, and
	// otherwise says what differs. Three kinds of row are judged differently:
	//   - A moved row whose CLOB was not written must end with an UPDATE that
	//     carries no CLOB.
	//   - A moved row of a generated scenario whose CLOB was written is judged
	//     on the last message anywhere in its block that carries its data. Where
	//     that message lands is not checked: a key update names no old key, so
	//     its CLOB may arrive on an id the row left.
	//   - Any other row is judged on delivered.
	verdict := func(id int64) string {
		evs := events[id]
		if untouched[id] {
			switch {
			case len(evs) == 0:
				return "no event delivered for the moved row"
			case evs[len(evs)-1].op != "update" || evs[len(evs)-1].clob != nil:
				return fmt.Sprintf("the CLOB of the row was not written, but its last event is %s with %s", evs[len(evs)-1].op, lvLen(evs[len(evs)-1].clob))
			}
			return ""
		}
		if relocated[id] && lvGenerated(id) && want[id] != nil {
			// The data of a row starts with its unique lvOwner prefix.
			w := *want[id]
			var last *lvEvent
			for bid := id - id%10; bid < id-id%10+lvBlockSlots; bid++ {
				for i, e := range events[bid] {
					if e.clob != nil && lvOwner(*e.clob) == lvOwner(w) && (last == nil || e.seq > last.seq) {
						last = &events[bid][i]
					}
				}
			}
			if last == nil {
				return fmt.Sprintf("the row moved and no message carries its CLOB (data of %q)", lvOwner(w))
			}
			return lvDiff(want[id], last.clob)
		}
		got, seen := delivered(id)
		if !seen {
			return "no CLOB delivered"
		}
		return lvDiff(want[id], got)
	}
	converged := func() bool {
		mu.Lock()
		defer mu.Unlock()
		for id := range want {
			if verdict(id) != "" {
				return false
			}
		}
		for id := range deleted {
			if lastOp(id) != "delete" {
				return false
			}
		}
		return true
	}
	t.Log("Then: the last delivered CLOB of every id converges to the expected value")
	if assert.Eventually(t, converged, time.Duration(lvEnvInt("LV_CONVERGE_SECONDS", 90))*time.Second, 200*time.Millisecond, "not every row reached its expected value") {
		// Let a stray later event, which would make the last value wrong, arrive.
		time.Sleep(3 * time.Second)
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, events[-1], "changes delivered without a key")
	t.Log("Then: each CLOB scenario delivered its expected value")
	dump := os.Getenv("LV_DUMP")
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			// On a failure, or when asked for, log the operations and the events of
			// every id of the scenario.
			defer func() {
				if t.Failed() || (dump != "" && strings.Contains(sc.name, dump)) {
					lvLogScenario(t, sc, events, want, deleted)
				}
			}()
			// Check each id once, whatever the number of its steps, and report
			// every failing id: a scenario may hold many rows.
			checked := map[int64]bool{}
			for _, txn := range sc.txns {
				for _, st := range txn {
					// A step that moves a key also checks the id the row moved to.
					for _, id := range []int64{st.id, st.moveTo} {
						if id == 0 || checked[id] {
							continue
						}
						checked[id] = true
						if _, held := want[id]; !held && !deleted[id] {
							continue // the row moved away and no row holds the id
						}
						evs := events[id]
						if !assert.NotEmptyf(t, evs, "id %d never delivered", id) {
							continue
						}
						if deleted[id] {
							// A deleted row ends with its DELETE, and no CLOB event follows.
							assert.Equalf(t, "delete", lastOp(id), "id %d (%d events): the last event must be the delete", id, len(evs))
							continue
						}
						if d := verdict(id); d != "" {
							assert.Failf(t, "wrong LOB value", "id %d (%d events): %s", id, len(evs), d)
						}
					}
				}
			}
		})
	}
}

// lvDiff describes how got differs from want, or returns "" when they are
// equal. It reports lengths and the first differing index, not the values.
func lvDiff(want, got *string) string {
	switch {
	case want == nil && got == nil:
		return ""
	case want == nil:
		return fmt.Sprintf("want NULL, got len=%d head=%.20q", len(*got), *got)
	case got == nil:
		return fmt.Sprintf("want len=%d head=%.20q, got NULL", len(*want), *want)
	case *want == *got:
		return ""
	}
	w, g := *want, *got
	i := 0
	for i < len(w) && i < len(g) && w[i] == g[i] {
		i++
	}
	tail := func(s string) string { return s[max(0, len(s)-20):] }
	head := func(s string, from int) string { return s[min(from, len(s)):min(from+20, len(s))] }
	return fmt.Sprintf("want len=%d (data of %q), got len=%d (data of %q), first difference at index %d: want [%q] got [%q]; want head=%.20q tail=%q; got head=%.20q tail=%q",
		len(w), lvOwner(w), len(g), lvOwner(g), i, head(w, i), head(g, i), w, tail(w), g, tail(g))
}

// lvLogScenario logs the operations of sc and, for each id it touches, the
// events delivered and the CLOB expected.
func lvLogScenario(t *testing.T, sc lvScenario, events map[int64][]lvEvent, want map[int64]*string, deleted map[int64]bool) {
	t.Helper()
	t.Logf("operations: %s", lvDescribe(sc))
	seen := map[int64]bool{}
	var ids []int64
	for _, txn := range sc.txns {
		for _, st := range txn {
			for _, id := range []int64{st.id, st.moveTo} {
				if id != 0 && !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		var evs []string
		for _, e := range events[id] {
			c := "-"
			if e.hasClob {
				c = lvLen(e.clob)
				if e.clob != nil {
					c += "(" + lvOwner(*e.clob) + ")"
				}
			}
			evs = append(evs, fmt.Sprintf("#%d %s %s", e.seq, e.op, c))
		}
		exp := "none"
		switch w, held := want[id]; {
		case deleted[id]:
			exp = "deleted"
		case held && w == nil:
			exp = "NULL"
		case held:
			exp = lvLen(w) + "(" + lvOwner(*w) + ")"
		}
		t.Logf("id %s: expected %s; events: %s", lvShortID(id), exp, strings.Join(evs, ", "))
	}
}

// lvOwner returns the unique prefix of a CLOB made by lvClob.
func lvOwner(s string) string {
	o, _, _ := strings.Cut(s[:min(len(s), 24)], "|")
	return o
}

// TestIntegrationOracleDBCDCLOBKeyOnlySupplementalLogging checks that a row
// that a transaction changes more than once, under key-only supplemental
// logging, is delivered by one INSERT that carries the last LOB value. With
// key-only logging, the WHERE clauses of one row name different columns in one
// transaction: the key alone, or the key and the columns the UPDATE changes.
func TestIntegrationOracleDBCDCLOBKeyOnlySupplementalLogging(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	ctx := t.Context()
	full := db.Schema + ".LOBKEYONLY"
	t.Logf("Given: CLOB table %s with key-only supplemental logging and a running LOB-enabled pipeline", full)
	db.MustExecContext(ctx, "CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, tag VARCHAR2(32), clobcol CLOB)")
	db.MustExecContext(ctx, "ALTER TABLE "+full+" ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS")

	type event struct {
		op   string
		clob *string
	}
	var (
		mu     sync.Mutex
		events = map[int64][]event{}
	)
	lvStartPipeline(t, connStr, db, lvVariant{table: "LOBKEYONLY"}, full, func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if !assert.NoError(t, err) {
				continue
			}
			var row map[string]any
			if !assert.NoError(t, json.Unmarshal(b, &row)) {
				continue
			}
			var id int64
			var clob *string
			for k, val := range row {
				switch strings.ToUpper(k) {
				case "ID":
					id = lvID(val)
				case "CLOBCOL":
					if s, ok := val.(string); ok {
						clob = &s
					}
				}
			}
			op, _ := msg.MetaGet("operation")
			events[id] = append(events[id], event{op, clob})
		}
		return nil
	})

	t.Log("When: a row's CLOB is rewritten and its TAG updated, inline (id 1) and out of row (id 2)")
	for _, stmts := range [][]string{
		{
			"INSERT INTO " + full + " VALUES (1, 'a', 'ins1')",
			"UPDATE " + full + " SET clobcol = 'upd1' WHERE id = 1",
			"UPDATE " + full + " SET tag = 'b' WHERE id = 1",
		},
		{
			"INSERT INTO " + full + " VALUES (2, 'a', rpad(to_clob('q'), 10000, 'q'))",
			"UPDATE " + full + " SET clobcol = rpad(to_clob('r'), 12000, 'r') WHERE id = 2",
			"UPDATE " + full + " SET tag = 'b' WHERE id = 2",
		},
	} {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		for _, stmt := range stmts {
			_, err = tx.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		require.NoError(t, tx.Commit())
	}

	t.Log("Then: each INSERT carries the last value, followed by the TAG UPDATE only")
	want := map[int64]string{1: "upd1", 2: strings.Repeat("r", 12000)}
	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events[1]) >= 2 && len(events[2]) >= 2
	}, 2*time.Minute, 200*time.Millisecond)
	time.Sleep(2 * time.Second) // let any extra event of the rows arrive

	mu.Lock()
	defer mu.Unlock()
	for id, value := range want {
		var ops []string
		for _, e := range events[id] {
			ops = append(ops, e.op)
		}
		assert.Equal(t, []string{"insert", "update"}, ops, "id %d", id)
		if len(events[id]) > 0 && assert.NotNil(t, events[id][0].clob, "id %d: INSERT without a CLOB", id) {
			assert.Empty(t, lvDiff(&value, events[id][0].clob), "id %d: CLOB of the INSERT", id)
		}
	}
}
